package rediswire

import (
	"bufio"
	"errors"
	"io"
	"strconv"
)

const (
	maxArgs       = 1 << 20
	maxBulkLength = 512 << 20
	maxInlineLen  = 16 << 20
)

var (
	errProtocol = errors.New("protocol error")
	errTooLarge = errors.New("request too large")
)

type requestReader struct {
	br    *bufio.Reader
	arena []byte
	args  [][]byte
	line  []byte
}

func newRequestReader(br *bufio.Reader) *requestReader {
	return &requestReader{br: br, line: make([]byte, 0, 256)}
}

func (r *requestReader) readLine() ([]byte, error) {
	line, err := r.br.ReadSlice('\n')
	if err == nil {
		// Strip CRLF or LF.
		n := len(line)
		if n > 0 && line[n-1] == '\n' {
			n--
		}
		if n > 0 && line[n-1] == '\r' {
			n--
		}
		out := r.line[:0]
		out = append(out, line[:n]...)
		r.line = out
		return out, nil
	}
	if err != bufio.ErrBufferFull {
		return nil, err
	}
	buf := append(r.line[:0], line...)
	total := len(buf)
	for {
		part, err := r.br.ReadSlice('\n')
		if err == nil {
			buf = append(buf, part...)
			n := len(buf)
			if n > maxInlineLen {
				return nil, errTooLarge
			}
			if n > 0 && buf[n-1] == '\n' {
				n--
			}
			if n > 0 && buf[n-1] == '\r' {
				n--
			}
			r.line = buf[:n]
			return r.line, nil
		}
		if err != bufio.ErrBufferFull {
			return nil, err
		}
		buf = append(buf, part...)
		total += len(part)
		if total > maxInlineLen {
			return nil, errTooLarge
		}
	}
}

func parseRespInt(line []byte) (int64, error) {
	if len(line) == 0 || len(line) > 20 {
		return 0, errProtocol
	}
	n, err := strconv.ParseInt(string(line), 10, 64)
	if err != nil {
		return 0, errProtocol
	}
	return n, nil
}

func (r *requestReader) appendArg(data []byte) []byte {
	start := len(r.arena)
	need := start + len(data)
	if cap(r.arena) < need {
		newCap := cap(r.arena) * 2
		if newCap < need {
			newCap = need
		}
		if newCap < 4096 {
			newCap = 4096
		}
		nb := make([]byte, need, newCap)
		copy(nb, r.arena[:start])
		r.arena = nb
	} else {
		r.arena = r.arena[:need]
	}
	copy(r.arena[start:need], data)
	return r.arena[start:need]
}

func (r *requestReader) readBulkPayload(n int) ([]byte, error) {
	start := len(r.arena)
	need := start + n
	if cap(r.arena) < need {
		newCap := cap(r.arena) * 2
		if newCap < need {
			newCap = need
		}
		if newCap < 4096 {
			newCap = 4096
		}
		nb := make([]byte, need, newCap)
		copy(nb, r.arena[:start])
		r.arena = nb
	} else {
		r.arena = r.arena[:need]
	}
	buf := r.arena[start:need]
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return nil, err
	}
	// Consume trailing CRLF (allow LF for robustness).
	c1, err := r.br.ReadByte()
	if err != nil {
		return nil, err
	}
	if c1 == '\r' {
		c2, err := r.br.ReadByte()
		if err != nil {
			return nil, err
		}
		if c2 != '\n' {
			return nil, errProtocol
		}
	} else if c1 != '\n' {
		return nil, errProtocol
	}
	return buf, nil
}

// readCommand parses one RESP array or inline command. Returned argument
// slices are valid until the next call to readCommand.
func (r *requestReader) readCommand() ([][]byte, error) {
	r.arena = r.arena[:0]
	r.args = r.args[:0]
	first, err := r.br.ReadByte()
	if err != nil {
		return nil, err
	}
	if first == '*' {
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		n, err := parseRespInt(line)
		if err != nil || n < 0 || n > maxArgs {
			return nil, errProtocol
		}
		if n == 0 {
			return r.args, nil
		}
		for i := int64(0); i < n; i++ {
			typ, err := r.br.ReadByte()
			if err != nil {
				return nil, err
			}
			switch typ {
			case '$':
				hl, err := r.readLine()
				if err != nil {
					return nil, err
				}
				l, err := parseRespInt(hl)
				if err != nil || l < 0 || l > maxBulkLength {
					return nil, errProtocol
				}
				b, err := r.readBulkPayload(int(l))
				if err != nil {
					return nil, err
				}
				r.args = append(r.args, b)
			case '+', ':':
				line, err := r.readLine()
				if err != nil {
					return nil, err
				}
				r.args = append(r.args, r.appendArg(line))
			default:
				return nil, errProtocol
			}
		}
		return r.args, nil
	}
	// Inline command: first byte is part of the line.
	rest, err := r.readLine()
	if err != nil {
		return nil, err
	}
	line := make([]byte, 0, len(rest)+1)
	line = append(line, first)
	line = append(line, rest...)
	r.line = line
	args := splitInline(line)
	for _, a := range args {
		r.args = append(r.args, r.appendArg(a))
	}
	return r.args, nil
}

func splitInline(line []byte) [][]byte {
	var out [][]byte
	i := 0
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) {
			break
		}
		cur := make([]byte, 0, 16)
		if line[i] == '"' || line[i] == '\'' {
			quote := line[i]
			i++
			for i < len(line) && line[i] != quote {
				if line[i] == '\\' && i+1 < len(line) {
					i++
					switch line[i] {
					case 'n':
						cur = append(cur, '\n')
					case 'r':
						cur = append(cur, '\r')
					case 't':
						cur = append(cur, '\t')
					default:
						cur = append(cur, line[i])
					}
					i++
					continue
				}
				cur = append(cur, line[i])
				i++
			}
			if i < len(line) {
				i++
			}
		} else {
			for i < len(line) && line[i] != ' ' && line[i] != '\t' {
				cur = append(cur, line[i])
				i++
			}
		}
		out = append(out, cur)
	}
	return out
}

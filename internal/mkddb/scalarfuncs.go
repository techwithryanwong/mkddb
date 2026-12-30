package mkddb

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	mrand "math/rand"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"world.local/playground/internal/mkddb/query"
)

func hasNilArg(args []any) bool {
	for _, a := range args {
		if a == nil {
			return true
		}
	}
	return false
}

func argOr(args []any, i int, def any) any {
	if i < len(args) && args[i] != nil {
		return args[i]
	}
	return def
}

func substrSQL(s string, pos int64, hasLen bool, length int64) string {
	rs := []rune(s)
	n := int64(len(rs))
	var start int64
	if pos > 0 {
		start = pos - 1
	} else if pos < 0 {
		start = n + pos
	} else {
		return ""
	}
	if start < 0 {
		start = 0
	}
	if start >= n {
		return ""
	}
	end := n
	if hasLen {
		if length <= 0 {
			return ""
		}
		if start+length < end {
			end = start + length
		}
	}
	return string(rs[start:end])
}

func ordinalSuffix(n int) string {
	switch n % 100 {
	case 11, 12, 13:
		return "th"
	}
	switch n % 10 {
	case 1:
		return "st"
	case 2:
		return "nd"
	case 3:
		return "rd"
	}
	return "th"
}

func formatDateTimeWithFrac(tm time.Time) string {
	if tm.Nanosecond() == 0 {
		return tm.Format("2006-01-02 15:04:05")
	}
	frac := strings.TrimRight(fmt.Sprintf("%06d", tm.Nanosecond()/1000), "0")
	return tm.Format("2006-01-02 15:04:05") + "." + frac
}

func formatTimeWithFrac(tm time.Time) string {
	if tm.Nanosecond() == 0 {
		return tm.Format("15:04:05")
	}
	frac := strings.TrimRight(fmt.Sprintf("%06d", tm.Nanosecond()/1000), "0")
	return tm.Format("15:04:05") + "." + frac
}

func mysqlFormatHas(format string, specs string) bool {
	for i := 0; i+1 < len(format); i++ {
		if format[i] == '%' {
			if idx := strings.IndexByte(specs, format[i+1]); idx >= 0 {
				return true
			}
			i++
		}
	}
	return false
}

func formatMySQLDateTime(tm time.Time, format string) string {
	var b strings.Builder
	r := []rune(format)
	for i := 0; i < len(r); i++ {
		if r[i] != '%' || i+1 >= len(r) {
			b.WriteRune(r[i])
			continue
		}
		i++
		switch r[i] {
		case 'Y':
			b.WriteString(tm.Format("2006"))
		case 'y':
			b.WriteString(tm.Format("06"))
		case 'm':
			b.WriteString(tm.Format("01"))
		case 'c':
			b.WriteString(strconv.Itoa(int(tm.Month())))
		case 'd':
			b.WriteString(tm.Format("02"))
		case 'e':
			b.WriteString(strconv.Itoa(tm.Day()))
		case 'H':
			b.WriteString(tm.Format("15"))
		case 'k':
			b.WriteString(strconv.Itoa(tm.Hour()))
		case 'h', 'I':
			b.WriteString(tm.Format("03"))
		case 'l':
			b.WriteString(strconv.Itoa(((tm.Hour() + 11) % 12) + 1))
		case 'i':
			b.WriteString(tm.Format("04"))
		case 's', 'S':
			b.WriteString(tm.Format("05"))
		case 'f':
			b.WriteString(fmt.Sprintf("%06d", tm.Nanosecond()/1000))
		case 'p':
			b.WriteString(tm.Format("PM"))
		case 'M':
			b.WriteString(tm.Format("January"))
		case 'b':
			b.WriteString(tm.Format("Jan"))
		case 'W':
			b.WriteString(tm.Format("Monday"))
		case 'a':
			b.WriteString(tm.Format("Mon"))
		case 'j':
			b.WriteString(fmt.Sprintf("%03d", tm.YearDay()))
		case 'T':
			b.WriteString(tm.Format("15:04:05"))
		case 'r':
			b.WriteString(tm.Format("03:04:05 PM"))
		case 'D':
			b.WriteString(fmt.Sprintf("%d%s", tm.Day(), ordinalSuffix(tm.Day())))
		case 'X':
			y, _ := calcWeekNonZero(tm, 2)
			b.WriteString(fmt.Sprintf("%04d", y))
		case 'x':
			y, _ := calcWeekNonZero(tm, 3)
			b.WriteString(fmt.Sprintf("%04d", y))
		case 'U':
			b.WriteString(fmt.Sprintf("%02d", mysqlWeekOf(tm, 0)))
		case 'u':
			b.WriteString(fmt.Sprintf("%02d", mysqlWeekOf(tm, 1)))
		case 'V':
			b.WriteString(fmt.Sprintf("%02d", mysqlWeekOf(tm, 2)))
		case 'v':
			b.WriteString(fmt.Sprintf("%02d", mysqlWeekOf(tm, 3)))
		case 'w':
			b.WriteString(strconv.Itoa(int(tm.Weekday())))
		case '%':
			b.WriteByte('%')
		default:
			b.WriteByte('%')
			b.WriteRune(r[i])
		}
	}
	return b.String()
}

func floorDivInt(a, b int) int {
	q := a / b
	r := a % b
	if r != 0 && ((r < 0) != (b < 0)) {
		q--
	}
	return q
}

func addMonthsClamped(tm time.Time, months int) time.Time {
	total := int(tm.Month()) - 1 + months
	q := floorDivInt(total, 12)
	month := total - q*12 + 1
	year := tm.Year() + q
	lastDay := time.Date(year, time.Month(month)+1, 0, 0, 0, 0, 0, tm.Location()).Day()
	day := tm.Day()
	if day > lastDay {
		day = lastDay
	}
	return time.Date(year, time.Month(month), day, tm.Hour(), tm.Minute(), tm.Second(), tm.Nanosecond(), tm.Location())
}

func weekStartOfDateUTC(t time.Time, startIdx int) time.Time {
	d := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	off := (int(d.Weekday()) - startIdx + 7) % 7
	return d.AddDate(0, 0, -off)
}

func firstWeekStartOfYearUTC(year, mode int) time.Time {
	jan1 := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
	startIdx := 0
	if mode%2 == 1 {
		startIdx = 1
	}
	offset := (int(jan1.Weekday()) - startIdx + 7) % 7
	ws := jan1.AddDate(0, 0, -offset)
	fourDay := mode == 1 || mode == 3 || mode == 4 || mode == 6
	if fourDay {
		if 7-offset >= 4 {
			return ws
		}
		return ws.AddDate(0, 0, 7)
	}
	// "First week has a Sunday/Monday in this year": first start day on/after Jan 1.
	if offset == 0 {
		return jan1
	}
	return jan1.AddDate(0, 0, 7-offset)
}

func calcWeekNonZero(t time.Time, mode int) (int, int) {
	if mode < 0 || mode > 7 {
		mode = 0
	}
	day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
	startIdx := 0
	if mode%2 == 1 {
		startIdx = 1
	}
	ws := weekStartOfDateUTC(day, startIdx)
	fs := firstWeekStartOfYearUTC(day.Year(), mode)
	nfs := firstWeekStartOfYearUTC(day.Year()+1, mode)
	if !ws.Before(nfs) {
		weeks := int(ws.Sub(nfs).Hours()/24/7) + 1
		return day.Year() + 1, weeks
	}
	if !ws.Before(fs) {
		weeks := int(ws.Sub(fs).Hours()/24/7) + 1
		return day.Year(), weeks
	}
	prev := day.Year() - 1
	pfs := firstWeekStartOfYearUTC(prev, mode)
	dec31 := time.Date(prev, 12, 31, 0, 0, 0, 0, time.UTC)
	lastWS := weekStartOfDateUTC(dec31, startIdx)
	nfsPrev := firstWeekStartOfYearUTC(prev+1, mode)
	if !lastWS.Before(nfsPrev) {
		lastWS = lastWS.AddDate(0, 0, -7)
	}
	if lastWS.Before(pfs) {
		return prev, 1
	}
	return prev, int(lastWS.Sub(pfs).Hours()/24/7) + 1
}

func mysqlWeekOf(t time.Time, mode int) int {
	if mode < 0 || mode > 7 {
		mode = 0
	}
	if mode == 0 || mode == 1 || mode == 4 || mode == 5 {
		day := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
		startIdx := 0
		if mode%2 == 1 {
			startIdx = 1
		}
		ws := weekStartOfDateUTC(day, startIdx)
		fs := firstWeekStartOfYearUTC(day.Year(), mode)
		nfs := firstWeekStartOfYearUTC(day.Year()+1, mode)
		if ws.Before(fs) && ws.Before(nfs) {
			return 0
		}
	}
	_, w := calcWeekNonZero(t, mode)
	return w
}

func mysqlLayoutToGo(format string) string {
	r := []rune(format)
	var b strings.Builder
	for i := 0; i < len(r); i++ {
		if r[i] != '%' || i+1 >= len(r) {
			b.WriteRune(r[i])
			continue
		}
		i++
		switch r[i] {
		case 'Y':
			b.WriteString("2006")
		case 'y':
			b.WriteString("06")
		case 'm':
			b.WriteString("01")
		case 'c':
			b.WriteString("1")
		case 'd':
			b.WriteString("02")
		case 'e':
			b.WriteString("2")
		case 'j':
			b.WriteString("002")
		case 'H', 'k':
			b.WriteString("15")
		case 'h', 'I', 'l':
			b.WriteString("03")
		case 'i':
			b.WriteString("04")
		case 's', 'S':
			b.WriteString("05")
		case 'f':
			b.WriteString("999999")
		case 'p':
			b.WriteString("PM")
		case 'M':
			b.WriteString("January")
		case 'b':
			b.WriteString("Jan")
		case 'W':
			b.WriteString("Monday")
		case 'a':
			b.WriteString("Mon")
		case 'T':
			b.WriteString("15:04:05")
		case 'r':
			b.WriteString("03:04:05 PM")
		case 'D':
			b.WriteString("2")
		case '%':
			b.WriteByte('%')
		default:
			b.WriteRune(r[i])
		}
	}
	return b.String()
}

func addTimeInterval(tm time.Time, iv sqlInterval, sign int) (time.Time, error) {
	n := iv.n * int64(sign)
	switch strings.ToUpper(iv.unit) {
	case "MICROSECOND":
		return tm.Add(time.Duration(n) * time.Microsecond), nil
	case "SECOND":
		return tm.Add(time.Duration(n) * time.Second), nil
	case "MINUTE":
		return tm.Add(time.Duration(n) * time.Minute), nil
	case "HOUR":
		return tm.Add(time.Duration(n) * time.Hour), nil
	case "DAY":
		return tm.AddDate(0, 0, int(n)), nil
	case "WEEK":
		return tm.AddDate(0, 0, int(n)*7), nil
	case "MONTH":
		return addMonthsClamped(tm, int(n)), nil
	case "QUARTER":
		return addMonthsClamped(tm, int(n)*3), nil
	case "YEAR":
		return addMonthsClamped(tm, int(n)*12), nil
	case "SECOND_MICROSECOND":
		return tm.Add(time.Duration(n) * time.Microsecond), nil
	case "MINUTE_MICROSECOND", "MINUTE_SECOND":
		return tm.Add(time.Duration(n) * time.Second), nil
	case "HOUR_MICROSECOND", "HOUR_SECOND", "HOUR_MINUTE":
		return tm.Add(time.Duration(n) * time.Second), nil
	case "DAY_MICROSECOND", "DAY_SECOND", "DAY_MINUTE", "DAY_HOUR":
		return tm.Add(time.Duration(n) * time.Second), nil
	case "YEAR_MONTH":
		return addMonthsClamped(tm, int((n/100)*12+(n%100))), nil
	}
	return tm, fmt.Errorf("unsupported interval unit %q", iv.unit)
}

func timestampDiffSQL(unit string, start, end time.Time) (int64, error) {
	switch strings.ToUpper(unit) {
	case "MICROSECOND":
		return end.Sub(start).Microseconds(), nil
	case "SECOND":
		return int64(end.Sub(start) / time.Second), nil
	case "MINUTE":
		return int64(end.Sub(start) / time.Minute), nil
	case "HOUR":
		return int64(end.Sub(start) / time.Hour), nil
	case "DAY":
		return int64(end.Sub(start) / (24 * time.Hour)), nil
	case "WEEK":
		return int64(end.Sub(start) / (7 * 24 * time.Hour)), nil
	case "MONTH":
		return timestampDiffMonths(start, end), nil
	case "QUARTER":
		return timestampDiffMonths(start, end) / 3, nil
	case "YEAR":
		return timestampDiffMonths(start, end) / 12, nil
	}
	return 0, fmt.Errorf("unsupported TIMESTAMPDIFF unit %q", unit)
}

func timestampDiffMonths(start, end time.Time) int64 {
	months := int64((end.Year()-start.Year())*12 + int(end.Month()) - int(start.Month()))
	startSOD := start.Hour()*3600 + start.Minute()*60 + start.Second()
	startNanos := start.Nanosecond()
	endSOD := end.Hour()*3600 + end.Minute()*60 + end.Second()
	endNanos := end.Nanosecond()
	endBeforeStartClock := end.Day() < start.Day()
	if end.Day() == start.Day() {
		if endSOD < startSOD || (endSOD == startSOD && endNanos < startNanos) {
			endBeforeStartClock = true
		}
	}
	if months > 0 && endBeforeStartClock {
		months--
	}
	if months < 0 {
		// end is earlier than start; adjust toward zero when the end clock is
		// at or after the start clock (not a full negative month).
		notBefore := end.Day() > start.Day() || (end.Day() == start.Day() && (endSOD > startSOD || (endSOD == startSOD && endNanos >= startNanos)))
		if notBefore {
			months++
		}
	}
	return months
}

func regexpReplaceSQL(s, pattern, repl string) (string, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return "", err
	}
	return re.ReplaceAllString(s, repl), nil
}

func jsonMarshalCompact(v any) (string, error) {
	return jsonMarshalMySQL(v), nil
}

func evalScalarFunc(ctx *evalCtx, fc *query.FuncCall, args []any) (any, error) {
	name := strings.ToUpper(fc.Name)

	// Functions that handle NULL args themselves.
	switch name {
	case "MYSQL_QUERY_ATTRIBUTE_STRING":
		if len(args) != 1 {
			return nil, fmt.Errorf("MYSQL_QUERY_ATTRIBUTE_STRING requires 1 argument")
		}
		if args[0] == nil || ctx.db == nil {
			return nil, nil
		}
		if v, ok := ctx.db.QueryAttribute(stringSQL(args[0])); ok {
			return v, nil
		}
		return nil, nil
	case "ISNULL":
		if len(args) != 1 {
			return nil, fmt.Errorf("ISNULL requires 1 argument")
		}
		if args[0] == nil {
			return int64(1), nil
		}
		return int64(0), nil
	case "CHARSET":
		if len(fc.Args) == 0 {
			return nil, fmt.Errorf("CHARSET requires 1 argument")
		}
		if len(args) > 0 && args[0] == nil {
			return "binary", nil
		}
		coll := ctx.sessionCollation()
		if c, _, err := ctx.exprCollationInfo(fc.Args[0]); err == nil && c != "" {
			coll = c
		}
		return charsetOfCollation(coll), nil
	case "COLLATION":
		if len(fc.Args) == 0 {
			return nil, fmt.Errorf("COLLATION requires 1 argument")
		}
		if len(args) > 0 && args[0] == nil {
			return "binary", nil
		}
		coll := ctx.sessionCollation()
		if c, _, err := ctx.exprCollationInfo(fc.Args[0]); err == nil && c != "" {
			coll = c
		}
		return coll, nil
	case "COERCIBILITY":
		if len(fc.Args) == 0 {
			return nil, fmt.Errorf("COERCIBILITY requires 1 argument")
		}
		switch e := fc.Args[0].(type) {
		case *query.CollateExpr:
			return int64(0), nil
		case *query.UnaryExpr:
			if strings.EqualFold(e.Op, "BINARY") {
				return int64(0), nil
			}
		case *query.ColumnRef:
			return int64(2), nil
		case *query.Literal:
			if e.Value == nil {
				return int64(6), nil
			}
			if _, ok := e.Value.(int64); ok {
				return int64(5), nil
			}
			if _, ok := e.Value.(float64); ok {
				return int64(5), nil
			}
			return int64(4), nil
		}
		if len(args) > 0 && args[0] == nil {
			return int64(6), nil
		}
		return int64(4), nil
	case "CONCAT_WS":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		sep := stringSQL(args[0])
		parts := make([]string, 0, len(args)-1)
		for _, a := range args[1:] {
			if a != nil {
				parts = append(parts, stringSQL(a))
			}
		}
		return strings.Join(parts, sep), nil
	case "JSON_ARRAY":
		arr := make([]any, len(args))
		for i, a := range args {
			arr[i] = jsonArgValue(ctx, fc, i, a)
		}
		return jsonMarshalMySQL(arr), nil
	case "JSON_OBJECT":
		if len(args)%2 != 0 {
			return nil, fmt.Errorf("JSON_OBJECT requires an even number of arguments")
		}
		obj := map[string]any{}
		for i := 0; i < len(args); i += 2 {
			if args[i] == nil {
				return nil, &mysqlDiagnosticError{code: 3158, state: "22032", message: "JSON documents may not contain NULL member names."}
			}
			obj[stringSQL(args[i])] = jsonArgValue(ctx, fc, i+1, args[i+1])
		}
		return jsonMarshalMySQL(obj), nil
	case "JSON_QUOTE":
		if len(args) != 1 || args[0] == nil {
			return nil, nil
		}
		var sb strings.Builder
		jsonWriteString(&sb, stringSQL(args[0]))
		return sb.String(), nil
	case "CONCAT":
		if len(args) == 0 {
			return "", nil
		}
		if hasNilArg(args) {
			return nil, nil
		}
		var b strings.Builder
		for _, a := range args {
			b.WriteString(stringSQL(a))
		}
		return b.String(), nil
	case "GREATEST", "LEAST":
		if len(args) == 0 || hasNilArg(args) {
			return nil, nil
		}
		best := args[0]
		for _, a := range args[1:] {
			c, n, err := compareSQL(a, best)
			if err != nil {
				return nil, err
			}
			if n {
				return nil, nil
			}
			if (name == "GREATEST" && c > 0) || (name == "LEAST" && c < 0) {
				best = a
			}
		}
		return best, nil
	case "COALESCE", "IFNULL", "IF", "NULLIF", "VALUES":
		return nil, nil // handled by evalFuncE
	}

	if hasNilArg(args) {
		return nil, nil
	}

	arg := func(i int) any { return argOr(args, i, nil) }
	switch name {
	// ---- string functions ----
	case "LENGTH", "OCTET_LENGTH", "BIT_LENGTH":
		n := int64(len(byteSQL(arg(0))))
		if name == "BIT_LENGTH" {
			n *= 8
		}
		return n, nil
	case "CHAR_LENGTH", "CHARACTER_LENGTH":
		return int64(utf8.RuneCountInString(stringSQL(arg(0)))), nil
	case "UPPER", "UCASE":
		return strings.ToUpper(stringSQL(arg(0))), nil
	case "LOWER", "LCASE":
		return strings.ToLower(stringSQL(arg(0))), nil
	case "SUBSTRING", "SUBSTR", "MID":
		if len(args) < 2 {
			return nil, fmt.Errorf("%s requires at least 2 arguments", name)
		}
		pos, _ := intSQL(arg(1))
		if len(args) >= 3 {
			l, _ := intSQL(arg(2))
			return substrSQL(stringSQL(arg(0)), pos, true, l), nil
		}
		return substrSQL(stringSQL(arg(0)), pos, false, 0), nil
	case "LEFT":
		if len(args) != 2 {
			return nil, fmt.Errorf("LEFT requires 2 arguments")
		}
		n, _ := intSQL(arg(1))
		rs := []rune(stringSQL(arg(0)))
		if n < 0 {
			n = 0
		}
		if n > int64(len(rs)) {
			n = int64(len(rs))
		}
		return string(rs[:n]), nil
	case "RIGHT":
		if len(args) != 2 {
			return nil, fmt.Errorf("RIGHT requires 2 arguments")
		}
		n, _ := intSQL(arg(1))
		rs := []rune(stringSQL(arg(0)))
		if n < 0 {
			n = 0
		}
		if n > int64(len(rs)) {
			n = int64(len(rs))
		}
		return string(rs[len(rs)-int(n):]), nil
	case "TRIM":
		return strings.TrimSpace(stringSQL(arg(0))), nil
	case "LTRIM":
		return strings.TrimLeft(stringSQL(arg(0)), " "), nil
	case "RTRIM":
		return strings.TrimRight(stringSQL(arg(0)), " "), nil
	case "REPLACE":
		if len(args) != 3 {
			return nil, fmt.Errorf("REPLACE requires 3 arguments")
		}
		return strings.ReplaceAll(stringSQL(arg(0)), stringSQL(arg(1)), stringSQL(arg(2))), nil
	case "INSTR":
		if len(args) != 2 {
			return nil, fmt.Errorf("INSTR requires 2 arguments")
		}
		i := strings.Index(stringSQL(arg(0)), stringSQL(arg(1)))
		if i < 0 {
			return int64(0), nil
		}
		return int64(utf8.RuneCountInString(stringSQL(arg(0))[:i]) + 1), nil
	case "LOCATE":
		if len(args) < 2 {
			return nil, fmt.Errorf("LOCATE requires at least 2 arguments")
		}
		str := stringSQL(arg(1))
		start := int64(1)
		if len(args) >= 3 {
			start, _ = intSQL(arg(2))
			if start < 1 {
				start = 1
			}
		}
		rs := []rune(str)
		if int(start-1) > len(rs) {
			return int64(0), nil
		}
		i := strings.Index(string(rs[start-1:]), stringSQL(arg(0)))
		if i < 0 {
			return int64(0), nil
		}
		return start + int64(utf8.RuneCountInString(string(rs[start-1:])[:i])), nil
	case "REVERSE":
		rs := []rune(stringSQL(arg(0)))
		for i, j := 0, len(rs)-1; i < j; i, j = i+1, j-1 {
			rs[i], rs[j] = rs[j], rs[i]
		}
		return string(rs), nil
	case "REPEAT":
		if len(args) != 2 {
			return nil, fmt.Errorf("REPEAT requires 2 arguments")
		}
		n, _ := intSQL(arg(1))
		if n < 0 {
			n = 0
		}
		if n > 1<<20 {
			return nil, fmt.Errorf("REPEAT count too large")
		}
		return strings.Repeat(stringSQL(arg(0)), int(n)), nil
	case "SPACE":
		n, _ := intSQL(arg(0))
		if n < 0 {
			n = 0
		}
		if n > 1<<20 {
			return nil, fmt.Errorf("SPACE count too large")
		}
		return strings.Repeat(" ", int(n)), nil
	case "ASCII":
		bs := byteSQL(arg(0))
		if len(bs) == 0 {
			return int64(0), nil
		}
		return int64(bs[0]), nil
	case "CHAR":
		var b []byte
		for _, a := range args {
			n, _ := intSQL(a)
			if n < 0 {
				n = 0
			}
			if n > 255 {
				n %= 256
			}
			b = append(b, byte(n))
		}
		return string(b), nil
	case "HEX":
		switch x := arg(0).(type) {
		case int64, int, int32:
			n, _ := intSQL(x)
			return strings.ToUpper(strconv.FormatUint(uint64(n), 16)), nil
		default:
			return strings.ToUpper(hex.EncodeToString(byteSQL(x))), nil
		}
	case "UNHEX":
		s := stringSQL(arg(0))
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, nil
		}
		return b, nil
	case "BIN":
		n, _ := intSQL(arg(0))
		return strconv.FormatUint(uint64(n), 2), nil
	case "OCT":
		n, _ := intSQL(arg(0))
		return strconv.FormatUint(uint64(n), 8), nil
	case "CONV":
		if len(args) != 3 {
			return nil, fmt.Errorf("CONV requires 3 arguments")
		}
		s := strings.TrimSpace(stringSQL(arg(0)))
		from, _ := intSQL(arg(1))
		to, _ := intSQL(arg(2))
		if from < 2 || from > 36 || to < 2 || to > 36 {
			return nil, nil
		}
		u, err := strconv.ParseUint(s, int(from), 64)
		if err != nil {
			n, err2 := strconv.ParseInt(s, int(from), 64)
			if err2 != nil {
				return nil, nil
			}
			u = uint64(n)
		}
		return strings.ToUpper(strconv.FormatUint(u, int(to))), nil
	case "FORMAT":
		if len(args) < 2 {
			return nil, fmt.Errorf("FORMAT requires 2 arguments")
		}
		f, _ := floatSQL(arg(0))
		d, _ := intSQL(arg(1))
		if d < 0 {
			d = 0
		}
		s := strconv.FormatFloat(f, 'f', int(d), 64)
		parts := strings.SplitN(s, ".", 2)
		intPart := parts[0]
		neg := strings.HasPrefix(intPart, "-")
		if neg {
			intPart = intPart[1:]
		}
		var rev []byte
		for i := len(intPart) - 1; i >= 0; i-- {
			rev = append(rev, intPart[i])
			if (len(intPart)-i)%3 == 0 && i > 0 {
				rev = append(rev, ',')
			}
		}
		for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
			rev[i], rev[j] = rev[j], rev[i]
		}
		out := string(rev)
		if neg {
			out = "-" + out
		}
		if len(parts) == 2 {
			out += "." + parts[1]
		}
		return out, nil
	case "LPAD", "RPAD":
		if len(args) != 3 {
			return nil, fmt.Errorf("%s requires 3 arguments", name)
		}
		s := stringSQL(arg(0))
		n, _ := intSQL(arg(1))
		pad := stringSQL(arg(2))
		rs := []rune(s)
		if n <= int64(len(rs)) {
			if n < 0 {
				n = 0
			}
			return string(rs[:n]), nil
		}
		if pad == "" {
			return nil, nil
		}
		need := int(n) - len(rs)
		pr := []rune(pad)
		fill := make([]rune, 0, need)
		for len(fill) < need {
			fill = append(fill, pr...)
		}
		fill = fill[:need]
		if name == "LPAD" {
			return string(fill) + s, nil
		}
		return s + string(fill), nil
	case "FIND_IN_SET":
		if len(args) != 2 {
			return nil, fmt.Errorf("FIND_IN_SET requires 2 arguments")
		}
		needle := stringSQL(arg(0))
		if strings.Contains(needle, ",") {
			return int64(0), nil
		}
		for i, part := range strings.Split(stringSQL(arg(1)), ",") {
			if part == needle {
				return int64(i + 1), nil
			}
		}
		return int64(0), nil
	case "FIELD":
		if len(args) < 2 {
			return int64(0), nil
		}
		for i, a := range args[1:] {
			c, n, err := compareSQL(args[0], a)
			if err == nil && !n && c == 0 {
				return int64(i + 1), nil
			}
		}
		return int64(0), nil
	case "ELT":
		if len(args) < 2 {
			return nil, nil
		}
		n, _ := intSQL(arg(0))
		if n < 1 || int(n) >= len(args) {
			return nil, nil
		}
		return args[n], nil
	case "SUBSTRING_INDEX":
		if len(args) != 3 {
			return nil, fmt.Errorf("SUBSTRING_INDEX requires 3 arguments")
		}
		s := stringSQL(arg(0))
		delim := stringSQL(arg(1))
		count, _ := intSQL(arg(2))
		if delim == "" {
			return "", nil
		}
		parts := strings.Split(s, delim)
		if count > 0 {
			if int(count) >= len(parts) {
				return s, nil
			}
			return strings.Join(parts[:count], delim), nil
		}
		if count < 0 {
			n := int(-count)
			if n >= len(parts) {
				return s, nil
			}
			return strings.Join(parts[len(parts)-n:], delim), nil
		}
		return "", nil
	case "REGEXP_LIKE":
		if len(args) < 2 || len(args) > 3 {
			return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_like'"}
		}
		matchType := ""
		if len(args) >= 3 {
			matchType = stringSQL(arg(2))
		}
		coll, cerr := ctx.collationFor(fc.Args[0], fc.Args[1])
		if cerr != nil {
			return nil, cerr
		}
		return sqlRegexpLike(stringSQL(arg(0)), stringSQL(arg(1)), matchType, coll, regexpValueBinary(args[0]) || regexpValueBinary(args[1]))
	case "REGEXP_REPLACE":
		if len(args) < 3 || len(args) > 6 {
			return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_replace'"}
		}
		var pos, occ int64 = 1, 0
		matchType := ""
		if len(args) >= 4 {
			n, ok := intSQL(args[3])
			if !ok {
				return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_replace'"}
			}
			pos = n
		}
		if len(args) >= 5 {
			n, ok := intSQL(args[4])
			if !ok {
				return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_replace'"}
			}
			occ = n
		}
		if len(args) >= 6 {
			matchType = stringSQL(args[5])
		}
		coll, cerr := ctx.collationFor(fc.Args[0], fc.Args[1])
		if cerr != nil {
			return nil, cerr
		}
		out, rerr := sqlRegexpReplace(stringSQL(arg(0)), stringSQL(arg(1)), stringSQL(arg(2)), pos, occ, matchType, coll, regexpValueBinary(args[0]) || regexpValueBinary(args[1]))
		if rerr != nil {
			return nil, rerr
		}
		return out, nil
	case "REGEXP_SUBSTR":
		if len(args) < 2 || len(args) > 5 {
			return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_substr'"}
		}
		var pos, occ int64 = 1, 1
		matchType := ""
		if len(args) >= 3 {
			n, ok := intSQL(args[2])
			if !ok {
				return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_substr'"}
			}
			pos = n
		}
		if len(args) >= 4 {
			n, ok := intSQL(args[3])
			if !ok {
				return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_substr'"}
			}
			occ = n
		}
		if len(args) >= 5 {
			matchType = stringSQL(args[4])
		}
		coll, cerr := ctx.collationFor(fc.Args[0], fc.Args[1])
		if cerr != nil {
			return nil, cerr
		}
		return sqlRegexpSubstr(stringSQL(arg(0)), stringSQL(arg(1)), pos, occ, matchType, coll, regexpValueBinary(args[0]) || regexpValueBinary(args[1]))
	case "REGEXP_INSTR":
		if len(args) < 2 || len(args) > 6 {
			return nil, &mysqlDiagnosticError{code: 1583, state: "42000", message: "Incorrect parameters in the call to native function 'regexp_instr'"}
		}
		var pos, occ, retOpt int64 = 1, 1, 0
		matchType := ""
		badArg := func() error {
			return &mysqlDiagnosticError{code: 3686, state: "HY000", message: "Index out of bounds in regular expression search."}
		}
		if len(args) >= 3 {
			n, ok := intSQL(args[2])
			if !ok {
				return nil, badArg()
			}
			pos = n
		}
		if len(args) >= 4 {
			n, ok := intSQL(args[3])
			if !ok {
				return nil, badArg()
			}
			occ = n
		}
		if len(args) >= 5 {
			n, ok := intSQL(args[4])
			if !ok {
				return nil, badArg()
			}
			retOpt = n
		}
		if len(args) >= 6 {
			matchType = stringSQL(args[5])
		}
		coll, cerr := ctx.collationFor(fc.Args[0], fc.Args[1])
		if cerr != nil {
			return nil, cerr
		}
		return sqlRegexpInstr(stringSQL(arg(0)), stringSQL(arg(1)), pos, occ, retOpt, matchType, coll, regexpValueBinary(args[0]) || regexpValueBinary(args[1]))

	// ---- numeric functions ----
	case "ABS":
		if isIntValue(arg(0)) {
			n, _ := intSQL(arg(0))
			if n < 0 {
				return -n, nil
			}
			return n, nil
		}
		f, _ := floatSQL(arg(0))
		return math.Abs(f), nil
	case "CEIL", "CEILING":
		f, _ := floatSQL(arg(0))
		return int64(math.Ceil(f)), nil
	case "FLOOR":
		f, _ := floatSQL(arg(0))
		return int64(math.Floor(f)), nil
	case "ROUND":
		if d, ok := args[0].(Decimal); ok {
			places := int64(0)
			if len(args) > 1 {
				places, _ = intSQL(arg(1))
			}
			return decimalRoundPlaces(d, int(places)), nil
		}
		f, _ := floatSQL(arg(0))
		d := int64(0)
		if len(args) > 1 {
			d, _ = intSQL(arg(1))
		}
		pow := math.Pow10(int(d))
		if d >= 0 {
			return math.Round(f*pow) / pow, nil
		}
		return math.Round(f/pow) * pow, nil
	case "TRUNCATE":
		if len(args) != 2 {
			return nil, fmt.Errorf("TRUNCATE requires 2 arguments")
		}
		if d, ok := args[0].(Decimal); ok {
			places, _ := intSQL(arg(1))
			return decimalTruncatePlaces(d, int(places)), nil
		}
		f, _ := floatSQL(arg(0))
		d, _ := intSQL(arg(1))
		pow := math.Pow10(int(d))
		if d >= 0 {
			return math.Trunc(f*pow) / pow, nil
		}
		return math.Trunc(f/pow) * pow, nil
	case "MOD":
		if len(args) != 2 {
			return nil, fmt.Errorf("MOD requires 2 arguments")
		}
		a, _ := intSQL(arg(0))
		b, _ := intSQL(arg(1))
		if b == 0 {
			return nil, nil
		}
		return a % b, nil
	case "POW", "POWER":
		a, _ := floatSQL(arg(0))
		b, _ := floatSQL(arg(1))
		return math.Pow(a, b), nil
	case "SQRT":
		f, _ := floatSQL(arg(0))
		if f < 0 {
			return nil, nil
		}
		return math.Sqrt(f), nil
	case "EXP":
		f, _ := floatSQL(arg(0))
		return math.Exp(f), nil
	case "LN":
		f, _ := floatSQL(arg(0))
		if f <= 0 {
			return nil, nil
		}
		return math.Log(f), nil
	case "LOG":
		f, _ := floatSQL(arg(0))
		if len(args) > 1 {
			base, _ := floatSQL(arg(0))
			x, _ := floatSQL(arg(1))
			if base <= 0 || base == 1 || x <= 0 {
				return nil, nil
			}
			return math.Log(x) / math.Log(base), nil
		}
		if f <= 0 {
			return nil, nil
		}
		return math.Log(f), nil
	case "LOG10":
		f, _ := floatSQL(arg(0))
		if f <= 0 {
			return nil, nil
		}
		return math.Log10(f), nil
	case "LOG2":
		f, _ := floatSQL(arg(0))
		if f <= 0 {
			return nil, nil
		}
		return math.Log2(f), nil
	case "SIN":
		f, _ := floatSQL(arg(0))
		return math.Sin(f), nil
	case "COS":
		f, _ := floatSQL(arg(0))
		return math.Cos(f), nil
	case "TAN":
		f, _ := floatSQL(arg(0))
		return math.Tan(f), nil
	case "ASIN":
		f, _ := floatSQL(arg(0))
		return math.Asin(f), nil
	case "ACOS":
		f, _ := floatSQL(arg(0))
		return math.Acos(f), nil
	case "ATAN":
		f, _ := floatSQL(arg(0))
		if len(args) > 1 {
			x, _ := floatSQL(arg(1))
			return math.Atan2(f, x), nil
		}
		return math.Atan(f), nil
	case "ATAN2":
		a, _ := floatSQL(arg(0))
		b, _ := floatSQL(arg(1))
		return math.Atan2(a, b), nil
	case "COT":
		f, _ := floatSQL(arg(0))
		if f == 0 {
			return nil, nil
		}
		return math.Cos(f) / math.Sin(f), nil
	case "PI":
		return math.Pi, nil
	case "RAND":
		return mrand.Float64(), nil
	case "SIGN":
		f, _ := floatSQL(arg(0))
		if f < 0 {
			return int64(-1), nil
		}
		if f > 0 {
			return int64(1), nil
		}
		return int64(0), nil
	case "DEGREES":
		f, _ := floatSQL(arg(0))
		return f * 180 / math.Pi, nil
	case "RADIANS":
		f, _ := floatSQL(arg(0))
		return f * math.Pi / 180, nil
	case "CRC32":
		h := crc32SQL(byteSQL(arg(0)))
		return int64(h), nil

	// ---- date/time functions ----
	case "NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE":
		tm := ctx.nowTime().In(ctx.sessionLocation())
		if len(args) > 0 {
			prec, _ := intSQL(args[0])
			if prec > 0 {
				return tm.Format("2006-01-02 15:04:05." + strings.Repeat("0", int(prec))), nil
			}
		}
		return tm.Format("2006-01-02 15:04:05"), nil
	case "CURDATE", "CURRENT_DATE":
		return ctx.nowTime().In(ctx.sessionLocation()).Format("2006-01-02"), nil
	case "CURTIME", "CURRENT_TIME":
		return ctx.nowTime().In(ctx.sessionLocation()).Format("15:04:05"), nil
	case "CONVERT_TZ":
		if len(args) != 3 {
			return nil, fmt.Errorf("CONVERT_TZ requires 3 arguments")
		}
		dt, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		fromLoc, ok1 := resolveTimeZoneName(stringSQL(arg(1)))
		toLoc, ok2 := resolveTimeZoneName(stringSQL(arg(2)))
		if !ok1 || !ok2 {
			return nil, nil
		}
		wall := time.Date(dt.Year(), dt.Month(), dt.Day(), dt.Hour(), dt.Minute(), dt.Second(), dt.Nanosecond(), fromLoc)
		out := wall.In(toLoc)
		if dt.Nanosecond() != 0 {
			return formatDateTimeWithFrac(out), nil
		}
		return out.Format("2006-01-02 15:04:05"), nil
	case "UTC_TIMESTAMP":
		return ctx.nowTime().UTC().Format("2006-01-02 15:04:05"), nil
	case "UTC_DATE":
		return ctx.nowTime().UTC().Format("2006-01-02"), nil
	case "UTC_TIME":
		return ctx.nowTime().UTC().Format("15:04:05"), nil
	case "DATE":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return tm.Format("2006-01-02"), nil
	case "TIME":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return tm.Format("15:04:05"), nil
	case "YEAR", "MONTH", "DAY", "DAYOFMONTH", "HOUR", "MINUTE", "SECOND", "MICROSECOND", "QUARTER", "DAYOFWEEK", "DAYOFYEAR", "WEEKDAY":
		unit := name
		if unit == "DAY" {
			unit = "DAY"
		}
		return extractSQL(unit, arg(0))
	case "WEEK", "YEARWEEK":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		mode := 0
		if len(args) > 1 {
			m, _ := intSQL(arg(1))
			mode = int(m)
		}
		if name == "YEARWEEK" {
			y, w := calcWeekNonZero(tm, mode)
			return int64(y*100 + w), nil
		}
		return int64(mysqlWeekOf(tm, mode)), nil
	case "DATE_FORMAT":
		if len(args) != 2 {
			return nil, fmt.Errorf("DATE_FORMAT requires 2 arguments")
		}
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return formatMySQLDateTime(tm, stringSQL(arg(1))), nil
	case "TIME_FORMAT":
		if len(args) != 2 {
			return nil, fmt.Errorf("TIME_FORMAT requires 2 arguments")
		}
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return formatMySQLDateTime(tm, stringSQL(arg(1))), nil
	case "STR_TO_DATE":
		if len(args) != 2 {
			return nil, fmt.Errorf("STR_TO_DATE requires 2 arguments")
		}
		format := stringSQL(arg(1))
		layout := mysqlLayoutToGo(format)
		input := stringSQL(arg(0))
		if strings.Contains(format, "%D") {
			reOrd := regexp.MustCompile(`(?i)\b(\d{1,2})(?:st|nd|rd|th)\b`)
			input = reOrd.ReplaceAllString(input, "$1")
		}
		tm, err := time.Parse(layout, input)
		if err != nil {
			return nil, nil
		}
		hasDate := mysqlFormatHas(format, "YymcdejbMwaUuVvXx")
		hasTime := mysqlFormatHas(format, "HkhIliSsSfTrp")
		hasFrac := mysqlFormatHas(format, "f")
		switch {
		case hasDate && hasTime:
			if hasFrac {
				return formatDateTimeWithFrac(tm), nil
			}
			return tm.Format("2006-01-02 15:04:05"), nil
		case hasTime && !hasDate:
			if hasFrac {
				return formatTimeWithFrac(tm), nil
			}
			return tm.Format("15:04:05"), nil
		default:
			return tm.Format("2006-01-02"), nil
		}
	case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
		if len(args) != 2 {
			return nil, fmt.Errorf("%s requires 2 arguments", name)
		}
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		sign := 1
		if name == "DATE_SUB" || name == "SUBDATE" {
			sign = -1
		}
		if iv, ok := args[1].(sqlInterval); ok {
			res, err := addTimeInterval(tm, iv, sign)
			if err != nil {
				return nil, err
			}
			if res.Hour() == 0 && res.Minute() == 0 && res.Second() == 0 && res.Nanosecond() == 0 && tm.Hour() == 0 && tm.Minute() == 0 && tm.Second() == 0 && tm.Nanosecond() == 0 {
				return res.Format("2006-01-02"), nil
			}
			return formatDateTimeWithFrac(res), nil
		}
		days, _ := intSQL(args[1])
		res := tm.AddDate(0, 0, int(days)*sign)
		if res.Hour() == 0 && res.Minute() == 0 && res.Second() == 0 && res.Nanosecond() == 0 && tm.Hour() == 0 && tm.Minute() == 0 && tm.Second() == 0 && tm.Nanosecond() == 0 {
			return res.Format("2006-01-02"), nil
		}
		return formatDateTimeWithFrac(res), nil
	case "DATEDIFF":
		if len(args) != 2 {
			return nil, fmt.Errorf("DATEDIFF requires 2 arguments")
		}
		a, ok1 := parseTimeSQL(arg(0))
		b, ok2 := parseTimeSQL(arg(1))
		if !ok1 || !ok2 {
			return nil, nil
		}
		da := time.Date(a.Year(), a.Month(), a.Day(), 0, 0, 0, 0, time.UTC)
		db := time.Date(b.Year(), b.Month(), b.Day(), 0, 0, 0, 0, time.UTC)
		return int64(da.Sub(db) / (24 * time.Hour)), nil
	case "TIMEDIFF":
		a, ok1 := parseTimeSQL(arg(0))
		b, ok2 := parseTimeSQL(arg(1))
		if !ok1 || !ok2 {
			return nil, nil
		}
		d := a.Sub(b)
		sign := ""
		if d < 0 {
			sign = "-"
			d = -d
		}
		h := int64(d / time.Hour)
		m := int64((d % time.Hour) / time.Minute)
		s := int64((d % time.Minute) / time.Second)
		return fmt.Sprintf("%s%02d:%02d:%02d", sign, h, m, s), nil
	case "TIMESTAMPDIFF":
		if len(args) != 3 {
			return nil, fmt.Errorf("TIMESTAMPDIFF requires 3 arguments")
		}
		start, ok1 := parseTimeSQL(arg(1))
		end, ok2 := parseTimeSQL(arg(2))
		if !ok1 || !ok2 {
			return nil, nil
		}
		return timestampDiffSQL(stringSQL(arg(0)), start, end)
	case "TIMESTAMPADD":
		if len(args) != 3 {
			return nil, fmt.Errorf("TIMESTAMPADD requires 3 arguments")
		}
		n, _ := intSQL(arg(1))
		tm, ok := parseTimeSQL(arg(2))
		if !ok {
			return nil, nil
		}
		res, err := addTimeInterval(tm, sqlInterval{n: n, unit: strings.ToUpper(stringSQL(arg(0)))}, 1)
		if err != nil {
			return nil, err
		}
		hasTime := tm.Hour() != 0 || tm.Minute() != 0 || tm.Second() != 0 || tm.Nanosecond() != 0
		hasResTime := res.Hour() != 0 || res.Minute() != 0 || res.Second() != 0 || res.Nanosecond() != 0
		if !hasTime && !hasResTime {
			return res.Format("2006-01-02"), nil
		}
		return formatDateTimeWithFrac(res), nil
	case "UNIX_TIMESTAMP":
		if len(args) == 0 {
			return int64(ctx.nowTime().Unix()), nil
		}
		var tm time.Time
		var ok bool
		if colType, typed := exprColumnType(ctx, fc.Args[0]); typed && colType.Kind == TypeDateTime && colType.IsTimestamp {
			if us, isMicros := intSQL(arg(0)); isMicros {
				return int64(us / 1_000_000), nil
			}
		}
		tm, ok = parseTimeSQL(arg(0))
		if !ok {
			return int64(0), nil
		}
		wall := time.Date(tm.Year(), tm.Month(), tm.Day(), tm.Hour(), tm.Minute(), tm.Second(), tm.Nanosecond(), ctx.sessionLocation())
		if tm.Nanosecond() == 0 {
			return wall.Unix(), nil
		}
		frac := strings.TrimRight(fmt.Sprintf("%09d", tm.Nanosecond()), "0")
		scale := len(frac)
		fracScaled, _ := strconv.ParseInt(frac, 10, 64)
		mul := int64(1)
		for i := 0; i < scale; i++ {
			mul *= 10
		}
		return Decimal{Scaled: wall.Unix()*mul + fracScaled, Scale: scale, Precision: 20}, nil
	case "FROM_UNIXTIME":
		if len(args) == 0 {
			return nil, nil
		}
		secPart := int64(0)
		nanoPart := int64(0)
		switch x := arg(0).(type) {
		case Decimal:
			f := x.Float64()
			secPart = int64(math.Floor(f))
			nanoPart = int64(math.Round((f - float64(secPart)) * 1e9))
		case int64:
			secPart = x
		case int:
			secPart = int64(x)
		case float64:
			secPart = int64(math.Floor(x))
			nanoPart = int64(math.Round((x - float64(secPart)) * 1e9))
		case float32:
			f := float64(x)
			secPart = int64(math.Floor(f))
			nanoPart = int64(math.Round((f - float64(secPart)) * 1e9))
		default:
			f, _ := floatSQL(x)
			secPart = int64(math.Floor(f))
			nanoPart = int64(math.Round((f - float64(secPart)) * 1e9))
		}
		if nanoPart >= 1e9 {
			secPart++
			nanoPart -= 1e9
		}
		if nanoPart < 0 {
			secPart--
			nanoPart += 1e9
		}
		tm := time.Unix(secPart, nanoPart).In(ctx.sessionLocation())
		if len(args) > 1 {
			return formatMySQLDateTime(tm, stringSQL(arg(1))), nil
		}
		return formatDateTimeWithFrac(tm), nil
	case "LAST_DAY":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		first := time.Date(tm.Year(), tm.Month(), 1, 0, 0, 0, 0, tm.Location())
		return first.AddDate(0, 1, -1).Format("2006-01-02"), nil
	case "MAKEDATE":
		if len(args) != 2 {
			return nil, fmt.Errorf("MAKEDATE requires 2 arguments")
		}
		y, _ := intSQL(arg(0))
		d, _ := intSQL(arg(1))
		if y < 0 || y > 9999 || d < 0 || d > 366 {
			return nil, nil
		}
		tm := time.Date(int(y), 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(d)-1)
		return tm.Format("2006-01-02"), nil
	case "MAKETIME":
		if len(args) != 3 {
			return nil, fmt.Errorf("MAKETIME requires 3 arguments")
		}
		h, _ := intSQL(arg(0))
		m, _ := intSQL(arg(1))
		s, _ := intSQL(arg(2))
		return fmt.Sprintf("%02d:%02d:%02d", h, m, s), nil
	case "TIME_TO_SEC":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return int64(tm.Hour()*3600 + tm.Minute()*60 + tm.Second()), nil
	case "SEC_TO_TIME":
		sec, _ := intSQL(arg(0))
		neg := sec < 0
		if neg {
			sec = -sec
		}
		s := fmt.Sprintf("%02d:%02d:%02d", sec/3600, (sec%3600)/60, sec%60)
		if neg {
			s = "-" + s
		}
		return s, nil
	case "TO_DAYS":
		tm, ok := parseTimeSQL(arg(0))
		if !ok {
			return nil, nil
		}
		return int64(tm.Unix()/86400) + 719528, nil
	case "FROM_DAYS":
		n, _ := intSQL(arg(0))
		days := n - 719528
		return time.Unix(days*86400, 0).UTC().Format("2006-01-02"), nil

	// ---- info / misc ----
	case "VERSION":
		return ServerVersion, nil
	case "DATABASE", "SCHEMA":
		if ctx.db != nil {
			return baseDirName(ctx.db.Dir()), nil
		}
		return nil, nil
	case "USER", "CURRENT_USER", "SESSION_USER", "SYSTEM_USER":
		return "root@localhost", nil
	case "CONNECTION_ID":
		return int64(1), nil
	case "LAST_INSERT_ID":
		return int64(0), nil
	case "ROW_COUNT":
		if ctx != nil && ctx.db != nil {
			return ctx.db.lastAffected, nil
		}
		return int64(-1), nil
	case "FOUND_ROWS":
		if ctx != nil && ctx.db != nil && ctx.db.foundRows > 0 {
			return ctx.db.foundRows, nil
		}
		return int64(-1), nil
	case "GROUP_REPLICATION_SET_AS_PRIMARY":
		if len(args) != 1 {
			return nil, fmt.Errorf("group_replication_set_as_primary requires 1 argument")
		}
		if ctx.db == nil {
			return int64(0), nil
		}
		if err := ctx.db.GroupSetAsPrimary(stringSQL(args[0])); err != nil {
			return nil, err
		}
		return int64(0), nil
	case "GROUP_REPLICATION_GET_PRIMARY_MEMBER_UUID":
		if ctx.db == nil {
			return nil, nil
		}
		return ctx.db.GroupPrimaryUUID(), nil
	case "GROUP_REPLICATION_GET_COMMUNICATION_PROTOCOL":
		if ctx.db == nil {
			return "8.0.27", nil
		}
		if v, ok := ctx.db.GroupVariable("group_replication_communication_protocol"); ok {
			return v, nil
		}
		return "8.0.27", nil
	case "GROUP_REPLICATION_SET_COMMUNICATION_PROTOCOL":
		if len(args) < 1 {
			return nil, fmt.Errorf("group_replication_set_communication_protocol requires 1 argument")
		}
		if ctx.db != nil {
			_ = ctx.db.GroupSetVariable("group_replication_communication_protocol", stringSQL(args[0]))
		}
		return int64(0), nil
	case "GROUP_REPLICATION_SWITCH_TO_SINGLE_PRIMARY_MODE":
		uuid := ""
		if len(args) > 0 {
			uuid = stringSQL(args[0])
		}
		if ctx.db != nil {
			if err := ctx.db.GroupSwitchPrimaryMode(true, uuid); err != nil {
				return nil, err
			}
		}
		return int64(0), nil
	case "GROUP_REPLICATION_SWITCH_TO_MULTI_PRIMARY_MODE":
		uuid := ""
		if len(args) > 0 {
			uuid = stringSQL(args[0])
		}
		if ctx.db != nil {
			if err := ctx.db.GroupSwitchPrimaryMode(false, uuid); err != nil {
				return nil, err
			}
		}
		return int64(0), nil
	case "GROUP_REPLICATION_GET_WRITE_CONCURRENCY":
		if ctx.db != nil {
			if v, ok := ctx.db.GroupVariable("group_replication_write_concurrency"); ok {
				return v, nil
			}
		}
		return int64(10), nil
	case "GROUP_REPLICATION_SET_WRITE_CONCURRENCY":
		if len(args) < 1 {
			return nil, fmt.Errorf("group_replication_set_write_concurrency requires 1 argument")
		}
		if ctx.db != nil {
			_ = ctx.db.GroupSetVariable("group_replication_write_concurrency", stringSQL(args[0]))
		}
		return int64(0), nil
	case "UUID":
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, err
		}
		b[6] = (b[6] & 0x0f) | 0x40
		b[8] = (b[8] & 0x3f) | 0x80
		return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
	case "UUID_SHORT":
		return int64(ctx.nowTime().UnixNano()), nil
	case "MD5":
		sum := md5.Sum(byteSQL(arg(0)))
		return hex.EncodeToString(sum[:]), nil
	case "SHA1", "SHA":
		sum := sha1.Sum(byteSQL(arg(0)))
		return hex.EncodeToString(sum[:]), nil
	case "SHA2":
		if len(args) < 2 {
			return nil, fmt.Errorf("SHA2 requires 2 arguments")
		}
		bits, _ := intSQL(arg(1))
		data := byteSQL(arg(0))
		switch bits {
		case 0, 256:
			s := sha256.Sum256(data)
			return hex.EncodeToString(s[:]), nil
		case 224:
			s := sha256.Sum256(data)
			return hex.EncodeToString(s[:])[:56], nil
		case 384:
			s := sha512.Sum384(data)
			return hex.EncodeToString(s[:]), nil
		case 512:
			s := sha512.Sum512(data)
			return hex.EncodeToString(s[:]), nil
		default:
			return nil, nil
		}
	case "INET_ATON":
		ip := net.ParseIP(stringSQL(arg(0))).To4()
		if ip == nil {
			return nil, nil
		}
		return int64(ip[0])<<24 | int64(ip[1])<<16 | int64(ip[2])<<8 | int64(ip[3]), nil
	case "INET_NTOA":
		n, _ := intSQL(arg(0))
		return fmt.Sprintf("%d.%d.%d.%d", byte(n>>24), byte(n>>16), byte(n>>8), byte(n)), nil
	case "BENCHMARK", "SLEEP":
		return int64(0), nil

	// ---- JSON functions ----
	case "WEIGHT_STRING":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		coll := "utf8mb4_general_ci"
		if ctx != nil && fc != nil && len(fc.Args) > 0 {
			if c, err := ctx.collationFor(fc.Args[0]); err == nil && c != "" {
				coll = c
			}
		}
		input := stringSQL(args[0])
		if fc != nil && fc.WeightAs != "" && fc.WeightLen > 0 {
			if strings.EqualFold(fc.WeightAs, "CHAR") {
				rs := []rune(input)
				if len(rs) > fc.WeightLen {
					rs = rs[:fc.WeightLen]
				}
				for len(rs) < fc.WeightLen {
					rs = append(rs, ' ')
				}
				input = string(rs)
			} else {
				b := []byte(input)
				if len(b) > fc.WeightLen {
					b = b[:fc.WeightLen]
				}
				for len(b) < fc.WeightLen {
					b = append(b, 0)
				}
				input = string(b)
			}
		}
		if out, ok := weightStringBytes(input, coll); ok {
			return string(out), nil
		}
		return input, nil
	case "JSON_VALID":
		return json.Valid(byteSQL(arg(0))), nil
	case "JSON_EXTRACT", "JSON_UNQUOTE":
		if len(args) < 2 && name == "JSON_EXTRACT" {
			return nil, nil
		}
		doc := stringSQL(arg(0))
		if name == "JSON_UNQUOTE" {
			if len(args) == 1 {
				s := stringSQL(args[0])
				if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
					var out string
					if json.Unmarshal([]byte(s), &out) == nil {
						return out, nil
					}
				}
				return s, nil
			}
			v, ok, err := jsonExtractChecked(doc, stringSQL(args[1]), "json_unquote", 1, 2)
			if err != nil {
				return nil, err
			}
			if !ok || v == nil {
				return nil, nil
			}
			if s, ok := v.(string); ok {
				return s, nil
			}
			return jsonMarshalMySQL(v), nil
		}
		if len(args) == 2 {
			v, ok, err := jsonExtractChecked(doc, stringSQL(args[1]), "json_extract", 1, 2)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, nil
			}
			return jsonMarshalMySQL(v), nil
		}
		if _, err := parseJSONDocArg(doc, "json_extract", 1); err != nil {
			return nil, err
		}
		results := make([]any, 0, len(args)-1)
		for i, p := range args[1:] {
			v, ok, err := jsonExtractChecked(doc, stringSQL(p), "json_extract", 1, i+2)
			if err != nil {
				return nil, err
			}
			if ok {
				results = append(results, v)
			} else {
				results = append(results, nil)
			}
		}
		return jsonMarshalMySQL(results), nil
	case "JSON_LENGTH":
		if len(args) < 1 {
			return nil, nil
		}
		path := "$"
		if len(args) >= 2 {
			path = stringSQL(args[1])
		}
		v, ok, err := jsonExtractChecked(stringSQL(args[0]), path, "json_length", 1, 2)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		switch x := v.(type) {
		case []any:
			return int64(len(x)), nil
		case map[string]any:
			return int64(len(x)), nil
		default:
			return int64(1), nil
		}
	case "JSON_KEYS":
		if len(args) < 1 {
			return nil, nil
		}
		path := "$"
		if len(args) >= 2 {
			path = stringSQL(args[1])
		}
		v, ok, err := jsonExtractChecked(stringSQL(args[0]), path, "json_keys", 1, 2)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		m, ok := v.(map[string]any)
		if !ok {
			return nil, nil
		}
		keys := make([]any, 0, len(m))
		for _, k := range jsonSortedKeys(m) {
			keys = append(keys, k)
		}
		return jsonMarshalMySQL(keys), nil
	case "JSON_TYPE":
		v, ok, err := jsonExtractChecked(stringSQL(arg(0)), "$", "json_type", 1, 0)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		if jsonNumericValue(v) && fc != nil && len(fc.Args) > 0 && jsonExpressionDecimalHint(ctx, fc.Args[0]) {
			return "DECIMAL", nil
		}
		return jsonTypeName(v), nil
	case "JSON_DEPTH":
		v, ok, err := jsonExtractChecked(stringSQL(arg(0)), "$", "json_depth", 1, 0)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, nil
		}
		return int64(jsonDepth(v)), nil
	case "JSON_CONTAINS":
		if len(args) < 2 {
			return nil, nil
		}
		var docVal any
		if len(args) >= 3 {
			path := stringSQL(args[2])
			if _, err := jsonParsePath(path); err != nil {
				return nil, err
			}
			v, ok, err := jsonExtractChecked(stringSQL(args[0]), path, "json_contains", 1, 3)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, nil
			}
			docVal = v
		} else {
			var err error
			docVal, err = parseJSONDocArg(stringSQL(args[0]), "json_contains", 1)
			if err != nil {
				return nil, err
			}
		}
		candVal, err := parseJSONDocArg(stringSQL(args[1]), "json_contains", 2)
		if err != nil {
			return nil, err
		}
		return jsonContains(docVal, candVal), nil
	case "JSON_CONTAINS_PATH":
		if len(args) < 3 {
			return nil, nil
		}
		doc := stringSQL(arg(0))
		if _, err := parseJSONDocArg(doc, "json_contains_path", 1); err != nil {
			return nil, err
		}
		mode := strings.ToLower(stringSQL(arg(1)))
		found := 0
		for i, p := range args[2:] {
			path := stringSQL(p)
			if _, err := jsonParsePath(path); err != nil {
				return nil, err
			}
			if _, ok, err := jsonExtractChecked(doc, path, "json_contains_path", 1, i+3); err != nil {
				return nil, err
			} else if ok {
				found++
			}
		}
		if mode == "all" {
			return found == len(args)-2, nil
		}
		return found > 0, nil
	case "JSON_SET", "JSON_INSERT", "JSON_REPLACE", "JSON_REMOVE", "JSON_ARRAY_APPEND":
		return jsonMutateSQLWithExpr(ctx, name, fc, args)
	case "JSON_MERGE_PATCH", "JSON_MERGE_PRESERVE":
		return jsonMergeSQL(args, name == "JSON_MERGE_PATCH", strings.ToLower(name))
	case "JSON_PRETTY":
		if arg(0) == nil {
			return nil, nil
		}
		out, err := jsonPrettySQL(stringSQL(arg(0)))
		if err != nil {
			return nil, err
		}
		return out, nil
	case "JSON_STORAGE_FREE":
		if len(args) > 0 && args[0] != nil {
			if _, err := parseJSONDocArg(stringSQL(args[0]), "json_storage_free", 1); err != nil {
				return nil, err
			}
		}
		return int64(0), nil
	case "JSON_STORAGE_SIZE":
		if len(args) > 0 && args[0] != nil {
			sz, err := jsonStorageSizeSQL(stringSQL(args[0]))
			if err != nil {
				return nil, err
			}
			return sz, nil
		}
		return int64(0), nil
	case "JSON_SCHEMA_VALID":
		if len(args) < 2 {
			return nil, nil
		}
		valid, _, err := jsonSchemaValidateReport(stringSQL(args[0]), stringSQL(args[1]))
		if err != nil {
			return nil, err
		}
		return valid, nil
	case "JSON_SCHEMA_VALIDATION_REPORT":
		if len(args) < 2 {
			return nil, nil
		}
		_, report, err := jsonSchemaValidateReport(stringSQL(args[0]), stringSQL(args[1]))
		if err != nil {
			return nil, err
		}
		if report == "" {
			report = jsonMarshalMySQL(map[string]any{"valid": true})
		}
		return report, nil
	case "JSON_ARRAY_INSERT":
		return jsonMutateSQLWithExpr(ctx, "JSON_ARRAY_INSERT", fc, args)
	case "JSON_MERGE":
		return jsonMergeSQL(args, false, "json_merge")
	case "INSERT":
		if len(args) != 4 {
			return nil, fmt.Errorf("INSERT requires 4 arguments")
		}
		str := stringSQL(arg(0))
		pos, _ := intSQL(arg(1))
		l, _ := intSQL(arg(2))
		newstr := stringSQL(arg(3))
		rs := []rune(str)
		start := int(pos - 1)
		if start < 0 {
			start = 0
		}
		if start > len(rs) {
			start = len(rs)
		}
		end := start + int(l)
		if end > len(rs) {
			end = len(rs)
		}
		return string(rs[:start]) + newstr + string(rs[end:]), nil
	case "INTERVAL":
		if len(args) < 2 {
			return int64(-1), nil
		}
		n, _ := floatSQL(args[0])
		if args[0] == nil {
			return int64(-1), nil
		}
		for i := 1; i < len(args); i++ {
			v, _ := floatSQL(args[i])
			if n < v {
				return int64(i), nil
			}
		}
		return int64(len(args)), nil
	case "EXTRACTVALUE":
		if len(args) < 2 {
			return nil, nil
		}
		return extractXMLValue(stringSQL(arg(0)), stringSQL(arg(1))), nil
	case "UPDATEXML":
		if len(args) < 3 {
			return nil, nil
		}
		return stringSQL(arg(0)), nil
	case "GET_LOCK", "RELEASE_LOCK", "IS_FREE_LOCK", "IS_USED_LOCK", "RELEASE_ALL_LOCKS":
		return int64(1), nil
	case "FORMAT_BYTES":
		return fmt.Sprintf("%d bytes", func() int64 { n, _ := intSQL(arg(0)); return n }()), nil
	case "FORMAT_PICO_TIME":
		return fmt.Sprintf("%d ps", func() int64 { n, _ := intSQL(arg(0)); return n }()), nil
	case "PS_CURRENT_THREAD_ID", "PS_THREAD_ID":
		return int64(1), nil
	case "GTID_SUBSET", "GTID_SUBTRACT":
		if name == "GTID_SUBSET" {
			return int64(1), nil
		}
		return "", nil
	case "WAIT_FOR_EXECUTED_GTID_SET", "WAIT_UNTIL_SQL_THREAD_AFTER_GTIDS":
		return int64(0), nil
	case "JSON_OVERLAPS":
		if len(args) < 2 {
			return nil, nil
		}
		if _, err := parseJSONDocArg(stringSQL(args[0]), "json_overlaps", 1); err != nil {
			return nil, err
		}
		if _, err := parseJSONDocArg(stringSQL(args[1]), "json_overlaps", 2); err != nil {
			return nil, err
		}
		return jsonOverlapsSQL(stringSQL(args[0]), stringSQL(args[1])), nil
	case "JSON_SEARCH":
		return jsonSearchResult(args)
	case "JSON_VALUE":
		if len(args) < 2 {
			return nil, fmt.Errorf("JSON_VALUE requires at least 2 arguments")
		}
		v, ok, err := jsonExtractChecked(stringSQL(arg(0)), stringSQL(arg(1)), "json_value", 1, 2)
		if err != nil {
			return nil, err
		}
		if !ok || v == nil {
			return nil, nil
		}
		switch x := v.(type) {
		case string:
			return x, nil
		case int64:
			return x, nil
		case uint64:
			return x, nil
		case float64:
			return x, nil
		case jsonDecimal:
			return string(x), nil
		case bool:
			if x {
				return "true", nil
			}
			return "false", nil
		default:
			return jsonMarshalMySQL(x), nil
		}
	case "ST_ASTEXT", "ST_ASWKT":
		if args[0] == nil {
			return nil, nil
		}
		return geometryWKT(args[0]), nil
	case "ST_ASBINARY", "ST_ASWKB":
		if args[0] == nil {
			return nil, nil
		}
		if wkb, ok := wkbFromGeometryValue(args[0]); ok {
			return wkb, nil
		}
		return byteSQL(arg(0)), nil
	case "ST_GEOMFROMTEXT", "ST_GEOMETRYFROMTEXT", "ST_GEOMCOLLFROMTEXT", "ST_GEOMCOLLFROMTXT",
		"ST_LINEFROMTEXT", "ST_LINESTRINGFROMTEXT", "ST_MLINEFROMTEXT", "ST_MULTILINESTRINGFROMTEXT",
		"ST_MPOINTFROMTEXT", "ST_MULTIPOINTFROMTEXT", "ST_MPOLYFROMTEXT", "ST_MULTIPOLYGONFROMTEXT",
		"ST_POINTFROMTEXT", "ST_POLYFROMTEXT", "ST_POLYGONFROMTEXT":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		wkt := strings.TrimSpace(stringSQL(arg(0)))
		var srid int64
		if len(args) >= 2 {
			if n, ok := intSQL(args[1]); ok {
				srid = n
			}
			if !isValidSRID(srid) {
				return nil, spatialReferenceUnknownErr(srid)
			}
		}
		g, ok := parseWKTObj(wkt)
		if !ok {
			return nil, &mysqlDiagnosticError{code: 3037, state: "22023", message: fmt.Sprintf("Invalid GIS data provided to function %s.", strings.ToLower(name))}
		}
		if sub := spatialConstructorSubtype(name); sub != "" && !geometryKindMatchesSubtype(g.Kind, sub) {
			return nil, &mysqlDiagnosticError{code: 3516, state: "22S01", message: fmt.Sprintf("WKT value is a geometry of unexpected type %s in %s.", g.Kind, strings.ToLower(name))}
		}
		return makeGeometryValue(srid, g.WKT()), nil
	case "ST_GEOMFROMWKB", "ST_GEOMETRYFROMWKB", "ST_GEOMCOLLFROMWKB", "ST_LINEFROMWKB",
		"ST_LINESTRINGFROMWKB", "ST_MLINEFROMWKB", "ST_MULTILINESTRINGFROMWKB", "ST_MPOINTFROMWKB",
		"ST_MULTIPOINTFROMWKB", "ST_MPOLYFROMWKB", "ST_MULTIPOLYGONFROMWKB", "ST_POINTFROMWKB",
		"ST_POLYFROMWKB", "ST_POLYGONFROMWKB":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		wkt, innerSRID, kind, err := wktFromWKB(byteSQL(args[0]), strings.ToLower(name))
		if err != nil {
			return nil, err
		}
		srid := innerSRID
		if len(args) >= 2 {
			if n, ok := intSQL(args[1]); ok {
				srid = n
			} else {
				srid = 0
			}
		}
		if !isValidSRID(srid) {
			return nil, spatialReferenceUnknownErr(srid)
		}
		if sub := spatialConstructorSubtype(name); sub != "" && !geometryKindMatchesSubtype(kind, sub) {
			return nil, &mysqlDiagnosticError{code: 3516, state: "22S01", message: fmt.Sprintf("WKB value is a geometry of unexpected type %s in %s.", kind, strings.ToLower(name))}
		}
		return makeGeometryValue(srid, wkt), nil
	case "ST_GEOMETRYTYPE":
		return stGeometryType(geometryWKT(arg(0))), nil
	case "ST_DIMENSION":
		return int64(stDimension(geometryWKT(arg(0)))), nil
	case "ST_ENVELOPE":
		return stringSQL(arg(0)), nil
	case "ST_ISSIMPLE", "ST_ISVALID", "ST_VALIDATE":
		return int64(1), nil
	case "ST_ISEMPTY":
		if strings.Contains(strings.ToUpper(geometryWKT(arg(0))), "EMPTY") {
			return int64(1), nil
		}
		return int64(0), nil
	case "ST_SRID":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		if len(args) >= 2 {
			n, ok := intSQL(args[1])
			if !ok {
				return nil, &mysqlDiagnosticError{code: 1210, state: "HY000", message: "Incorrect arguments to ST_SRID"}
			}
			if !isValidSRID(n) {
				return nil, spatialReferenceUnknownErr(n)
			}
			if v, ok2 := geometryWithNewSRID(args[0], n); ok2 {
				return v, nil
			}
			return nil, &mysqlDiagnosticError{code: 3037, state: "HY000", message: "Invalid GIS data provided to function st_srid."}
		}
		return geometrySRIDOf(args[0]), nil
	case "ST_X":
		return stCoord(geometryWKT(arg(0)), 0), nil
	case "ST_Y":
		return stCoord(geometryWKT(arg(0)), 1), nil
	case "ST_LATITUDE", "ST_LONGITUDE":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		srid := geometrySRIDOf(args[0])
		if !isGeographicSRID(srid) {
			return nil, &mysqlDiagnosticError{code: 3726, state: "22S00", message: fmt.Sprintf("Function %s is only defined for geographic spatial reference systems, but one of its arguments is in SRID %d, which is not geographic.", strings.ToLower(name), srid)}
		}
		if name == "ST_LATITUDE" {
			return stCoord(geometryWKT(args[0]), 0), nil
		}
		return stCoord(geometryWKT(args[0]), 1), nil
	case "ST_LENGTH":
		return stLength(geometryWKT(arg(0))), nil
	case "ST_AREA":
		return stArea(geometryWKT(arg(0))), nil
	case "ST_NUMPOINTS":
		return stNumPoints(geometryWKT(arg(0))), nil
	case "ST_NUMGEOMETRIES":
		return stNumGeometries(geometryWKT(arg(0))), nil
	case "ST_ISCLOSED":
		return stIsClosed(geometryWKT(arg(0))), nil
	case "ST_STARTPOINT", "ST_ENDPOINT", "ST_CENTROID", "ST_EXTERIORRING", "ST_GEOMETRYN", "ST_POINTN":
		return stringSQL(arg(0)), nil
	case "ST_NUMINTERIORRINGS", "ST_NUMINTERIORRING":
		return int64(0), nil
	case "ST_INTERIORRINGN":
		return nil, nil
	case "ST_GEOHASH":
		return stGeohash(geometryWKT(arg(0))), nil
	case "ST_LATFROMGEOHASH", "ST_LONGFROMGEOHASH":
		return float64(0), nil
	case "ST_POINTFROMGEOHASH":
		return "POINT(0 0)", nil
	case "ST_ASGEOJSON":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		return stGeoJSONNew(args[0]), nil
	case "ST_DISTANCE":
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		s1, g1, ok1 := geomSRIDAndObj(args[0])
		s2, g2, ok2 := geomSRIDAndObj(args[1])
		w1, w2 := geometryWKT(args[0]), geometryWKT(args[1])
		if ok1 && ok2 {
			if s1 != s2 {
				return nil, spatialSRIDMismatchErr(name, s1, s2)
			}
			if isGeographicSRID(s1) {
				return geographicDistanceObjs(g1, g2), nil
			}
		}
		return stDistanceWKT(w1, w2), nil
	case "ST_CONTAINS", "ST_INTERSECTS", "ST_WITHIN", "ST_EQUALS", "ST_TOUCHES", "ST_CROSSES", "ST_OVERLAPS":
		if len(args) < 2 || args[0] == nil || args[1] == nil {
			return nil, nil
		}
		s1, _, ok1 := geomSRIDAndObj(args[0])
		s2, _, ok2 := geomSRIDAndObj(args[1])
		if ok1 && ok2 && s1 != s2 {
			return nil, spatialSRIDMismatchErr(name, s1, s2)
		}
		return stRelateWKT(name, geometryWKT(args[0]), geometryWKT(args[1])), nil
	case "ST_BUFFER", "ST_CONVEXHULL", "ST_DIFFERENCE", "ST_UNION", "ST_INTERSECTION", "ST_SYMDIFFERENCE", "ST_COLLECT", "ST_TRANSFORM":
		return stringSQL(arg(0)), nil
	case "ST_FLIPCOORDINATES":
		if len(args) < 1 || args[0] == nil {
			return nil, nil
		}
		if srid, g, ok := geomSRIDAndObj(args[0]); ok {
			g = g.swapAxes()
			return makeGeometryValue(srid, g.WKT()), nil
		}
		return stringSQL(args[0]), nil
	case "ST_POINT", "ST_MAKEPOINT":
		if len(args) >= 2 {
			return fmt.Sprintf("POINT(%v %v)", stringSQL(args[0]), stringSQL(args[1])), nil
		}
		return "POINT(0 0)", nil
	}
	if strings.HasPrefix(name, "ST_") {
		if len(args) > 0 && args[0] != nil {
			if strings.Contains(name, "ASBINARY") || strings.Contains(name, "ASWKB") {
				if wkb, ok := wkbFromGeometryValue(args[0]); ok {
					return wkb, nil
				}
				return byteSQL(args[0]), nil
			}
			return stringSQL(args[0]), nil
		}
		return nil, nil
	}
	return nil, fmt.Errorf("unsupported function %s", strings.ToUpper(fc.Name))
}

func spatialConstructorSubtype(name string) string {
	n := strings.ToUpper(name)
	n = strings.TrimSuffix(n, "FROMTEXT")
	n = strings.TrimSuffix(n, "FROMTXT")
	n = strings.TrimSuffix(n, "FROMWKB")
	switch n {
	case "ST_POINT":
		return "POINT"
	case "ST_LINE", "ST_LINESTRING":
		return "LINESTRING"
	case "ST_POLY", "ST_POLYGON":
		return "POLYGON"
	case "ST_MPOINT", "ST_MULTIPOINT":
		return "MULTIPOINT"
	case "ST_MLINE", "ST_MULTILINESTRING":
		return "MULTILINESTRING"
	case "ST_MPOLY", "ST_MULTIPOLYGON":
		return "MULTIPOLYGON"
	case "ST_GEOMCOLL", "ST_GEOMETRYCOLLECTION":
		return "GEOMETRYCOLLECTION"
	}
	return ""
}

func geometryKindMatchesSubtype(kind, subtype string) bool {
	if subtype == "" || strings.EqualFold(subtype, "GEOMETRY") {
		return true
	}
	if strings.EqualFold(subtype, "GEOMCOLLECTION") {
		subtype = "GEOMETRYCOLLECTION"
	}
	if strings.EqualFold(subtype, "GEOMETRYCOLLECTION") &&
		(strings.EqualFold(kind, "GEOMETRYCOLLECTION") || strings.HasPrefix(strings.ToUpper(kind), "MULTI")) {
		return true
	}
	return strings.EqualFold(kind, subtype)
}

func stGeometryType(wkt string) string {
	u := strings.ToUpper(strings.TrimSpace(wkt))
	switch {
	case strings.HasPrefix(u, "POINT"):
		return "ST_Point"
	case strings.HasPrefix(u, "LINESTRING"):
		return "ST_LineString"
	case strings.HasPrefix(u, "POLYGON"):
		return "ST_Polygon"
	case strings.HasPrefix(u, "MULTIPOINT"):
		return "ST_MultiPoint"
	case strings.HasPrefix(u, "MULTILINESTRING"):
		return "ST_MultiLineString"
	case strings.HasPrefix(u, "MULTIPOLYGON"):
		return "ST_MultiPolygon"
	case strings.HasPrefix(u, "GEOMETRYCOLLECTION"), strings.HasPrefix(u, "GEOMCOLLECTION"):
		return "ST_GeometryCollection"
	}
	return "ST_Geometry"
}

func stDimension(wkt string) int {
	t := stGeometryType(wkt)
	switch t {
	case "ST_Point", "ST_MultiPoint":
		return 0
	case "ST_LineString", "ST_MultiLineString":
		return 1
	case "ST_Polygon", "ST_MultiPolygon":
		return 2
	default:
		return 2
	}
}

func stCoord(wkt string, which int) any {
	start := strings.IndexByte(wkt, '(')
	if start < 0 {
		return nil
	}
	inner := wkt[start+1:]
	if end := strings.IndexByte(inner, ')'); end >= 0 {
		inner = inner[:end]
	}
	inner = strings.Trim(inner, "( ")
	fields := strings.FieldsFunc(inner, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' })
	if which < len(fields) {
		if f, err := strconv.ParseFloat(fields[which], 64); err == nil {
			return f
		}
	}
	return nil
}

func stNumPoints(wkt string) int64 {
	start := strings.IndexByte(wkt, '(')
	if start < 0 {
		return 0
	}
	inner := wkt[start+1:]
	if end := strings.LastIndexByte(inner, ')'); end >= 0 {
		inner = inner[:end]
	}
	inner = strings.Trim(inner, "() ")
	parts := strings.Split(inner, ",")
	var n int64
	for _, p := range parts {
		if strings.Contains(p, "(") {
			// Multi geometry element; count its coordinates.
			n += stNumPoints(p)
		} else if len(strings.Fields(p)) > 0 {
			n++
		}
	}
	return n
}

func stNumGeometries(wkt string) int64 {
	u := strings.ToUpper(wkt)
	if !strings.Contains(u, "MULTI") && !strings.Contains(u, "GEOMETRYCOLLECTION") && !strings.Contains(u, "GEOMCOLLECTION") {
		return 1
	}
	start := strings.IndexByte(wkt, '(')
	end := strings.LastIndexByte(wkt, ')')
	if start < 0 || end <= start {
		return 0
	}
	depth := 0
	count := int64(0)
	for _, c := range wkt[start+1 : end] {
		switch c {
		case '(':
			depth++
			if depth == 1 {
				count++
			}
		case ')':
			depth--
		}
	}
	if depth == 0 {
		if count == 0 {
			return 0
		}
		return count
	}
	return count
}

func stIsClosed(wkt string) int64 {
	start := strings.IndexByte(wkt, '(')
	end := strings.LastIndexByte(wkt, ')')
	if start < 0 || end <= start {
		return 0
	}
	inner := strings.Trim(strings.TrimSpace(wkt[start+1:end]), "() ")
	parts := strings.Split(inner, ",")
	if len(parts) < 2 {
		return 0
	}
	return boolInt(strings.TrimSpace(parts[0]) == strings.TrimSpace(parts[len(parts)-1]))
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func stLength(wkt string) float64 {
	start := strings.IndexByte(wkt, '(')
	end := strings.LastIndexByte(wkt, ')')
	if start < 0 || end <= start {
		return 0
	}
	inner := strings.Trim(strings.TrimSpace(wkt[start+1:end]), "() ")
	parts := strings.Split(inner, ",")
	var total float64
	var px, py float64
	have := false
	for _, p := range parts {
		f := strings.Fields(strings.Trim(p, "() "))
		if len(f) < 2 {
			continue
		}
		x, err1 := strconv.ParseFloat(f[0], 64)
		y, err2 := strconv.ParseFloat(f[1], 64)
		if err1 != nil || err2 != nil {
			continue
		}
		if have {
			dx, dy := x-px, y-py
			total += math.Sqrt(dx*dx + dy*dy)
		}
		px, py = x, y
		have = true
	}
	return total
}

func stArea(wkt string) float64 {
	t := stGeometryType(wkt)
	if t != "ST_Polygon" && t != "ST_MultiPolygon" {
		return 0
	}
	start := strings.IndexByte(wkt, '(')
	end := strings.LastIndexByte(wkt, ')')
	if start < 0 || end <= start {
		return 0
	}
	inner := strings.Trim(strings.TrimSpace(wkt[start+1:end]), "() ")
	parts := strings.Split(inner, ",")
	var pts [][2]float64
	for _, p := range parts {
		f := strings.Fields(strings.Trim(p, "() "))
		if len(f) < 2 {
			continue
		}
		x, err1 := strconv.ParseFloat(f[0], 64)
		y, err2 := strconv.ParseFloat(f[1], 64)
		if err1 == nil && err2 == nil {
			pts = append(pts, [2]float64{x, y})
		}
	}
	if len(pts) < 3 {
		return 0
	}
	var sum float64
	for i := 0; i < len(pts); i++ {
		j := (i + 1) % len(pts)
		sum += pts[i][0]*pts[j][1] - pts[j][0]*pts[i][1]
	}
	if sum < 0 {
		sum = -sum
	}
	return sum / 2
}

func stGeohash(wkt string) string {
	alphabet := "0123456789bcdefghjkmnpqrstuvwxyz"
	var lat, lon float64
	if p, ok := stPointCoords(wkt); ok {
		lon, lat = p[0], p[1]
	}
	lonMin, lonMax := -180.0, 180.0
	latMin, latMax := -90.0, 90.0
	out := make([]byte, 0, 12)
	bit, ch, even := 0, 0, true
	for i := 0; i < 12; {
		if even {
			mid := (lonMin + lonMax) / 2
			if lon >= mid {
				ch = (ch << 1) | 1
				lonMin = mid
			} else {
				ch <<= 1
				lonMax = mid
			}
		} else {
			mid := (latMin + latMax) / 2
			if lat >= mid {
				ch = (ch << 1) | 1
				latMin = mid
			} else {
				ch <<= 1
				latMax = mid
			}
		}
		even = !even
		bit++
		if bit == 5 {
			out = append(out, alphabet[ch])
			i++
			bit, ch = 0, 0
		}
	}
	return string(out)
}

func stPointCoords(wkt string) ([2]float64, bool) {
	start := strings.IndexByte(wkt, '(')
	if start < 0 {
		return [2]float64{}, false
	}
	inner := wkt[start+1:]
	if end := strings.IndexByte(inner, ')'); end >= 0 {
		inner = inner[:end]
	}
	f := strings.FieldsFunc(inner, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' })
	if len(f) < 2 {
		return [2]float64{}, false
	}
	x, e1 := strconv.ParseFloat(f[0], 64)
	y, e2 := strconv.ParseFloat(f[1], 64)
	if e1 != nil || e2 != nil {
		return [2]float64{}, false
	}
	return [2]float64{x, y}, true
}

func stAsGeoJSON(wkt string) string {
	t := stGeometryType(wkt)
	short := strings.TrimPrefix(t, "ST_")
	if p, ok := stPointCoords(wkt); ok {
		b, _ := json.Marshal(map[string]any{"type": short, "coordinates": []float64{p[0], p[1]}})
		return string(b)
	}
	b, _ := json.Marshal(map[string]any{"type": short})
	return string(b)
}

func extractXMLValue(xmlStr, xpath string) any {
	// Minimal XPath subset support for /a/b/text() style paths.
	path := strings.TrimSpace(xpath)
	path = strings.TrimSuffix(path, "/text()")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 {
		return ""
	}
	tag := parts[len(parts)-1]
	if i := strings.IndexByte(tag, '['); i >= 0 {
		tag = tag[:i]
	}
	re := regexp.MustCompile(`(?is)<` + regexp.QuoteMeta(tag) + `(?:\s[^>]*)?>(.*?)</` + regexp.QuoteMeta(tag) + `>`)
	m := re.FindStringSubmatch(xmlStr)
	if m == nil {
		return ""
	}
	return m[1]
}

func jsonOverlapsSQL(a, b string) bool {
	var av, bv any
	if json.Unmarshal([]byte(a), &av) != nil || json.Unmarshal([]byte(b), &bv) != nil {
		return false
	}
	if aa, ok := av.([]any); ok {
		if ba, ok := bv.([]any); ok {
			for _, x := range aa {
				for _, y := range ba {
					if jsonContains(x, y) || jsonContains(y, x) {
						return true
					}
				}
			}
		}
	}
	if am, ok := av.(map[string]any); ok {
		if bm, ok := bv.(map[string]any); ok {
			for k, x := range am {
				if y, exists := bm[k]; exists && (jsonContains(x, y) || jsonContains(y, x)) {
					return true
				}
			}
		}
	}
	return false
}

func baseDirName(dir string) string {
	dir = strings.TrimRight(dir, "/")
	if i := strings.LastIndexByte(dir, '/'); i >= 0 {
		return dir[i+1:]
	}
	return dir
}

func jsonDepth(v any) int {
	switch x := v.(type) {
	case []any:
		max := 0
		for _, it := range x {
			if d := jsonDepth(it); d > max {
				max = d
			}
		}
		return 1 + max
	case map[string]any:
		max := 0
		for _, it := range x {
			if d := jsonDepth(it); d > max {
				max = d
			}
		}
		return 1 + max
	}
	return 1
}

func jsonContains(doc, cand any) bool {
	if m, ok := doc.(map[string]any); ok {
		cm, ok := cand.(map[string]any)
		if !ok {
			return false
		}
		for k, cv := range cm {
			dv, exists := m[k]
			if !exists || !jsonContains(dv, cv) {
				return false
			}
		}
		return true
	}
	if arr, ok := doc.([]any); ok {
		if ca, ok := cand.([]any); ok {
			for _, c := range ca {
				if !jsonContains(doc, c) {
					return false
				}
			}
			return true
		}
		for _, it := range arr {
			if jsonContains(it, cand) {
				return true
			}
		}
		return false
	}
	return jsonValuesEqual(doc, cand)
}

func jsonExprProducesDocument(e query.Expr) bool {
	call, ok := e.(*query.FuncCall)
	if !ok {
		return false
	}
	switch strings.ToUpper(call.Name) {
	case "JSON_OBJECT", "JSON_ARRAY", "JSON_EXTRACT", "JSON_SET", "JSON_INSERT",
		"JSON_REPLACE", "JSON_REMOVE", "JSON_MERGE_PATCH", "JSON_MERGE_PRESERVE",
		"JSON_MERGE", "JSON_ARRAY_APPEND", "JSON_ARRAY_INSERT", "JSON_PRETTY":
		return true
	}
	return false
}

func jsonDocumentArg(fc *query.FuncCall, idx int, v any) any {
	if fc != nil && idx >= 0 && idx < len(fc.Args) && jsonExprProducesDocument(fc.Args[idx]) {
		if s, ok := v.(string); ok {
			if d, ok := jsonUnmarshalAny(s); ok {
				return d
			}
		}
	}
	return v
}

func jsonMutateSQLWithExpr(ctx *evalCtx, name string, fc *query.FuncCall, args []any) (any, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("%s requires at least 2 arguments", name)
	}
	doc, err := parseJSONDocArg(stringSQL(args[0]), strings.ToLower(name), 1)
	if err != nil {
		return nil, err
	}
	upper := strings.ToUpper(name)
	mode := "set"
	switch upper {
	case "JSON_INSERT":
		mode = "insert"
	case "JSON_REPLACE":
		mode = "replace"
	case "JSON_REMOVE":
		mode = "remove"
	case "JSON_ARRAY_APPEND":
		mode = "array_append"
	case "JSON_ARRAY_INSERT":
		mode = "array_insert"
	}
	if upper == "JSON_REMOVE" {
		for _, p := range args[1:] {
			nd, _, err := jsonMutateSQLValue(doc, stringSQL(p), nil, "remove")
			if err != nil {
				return nil, err
			}
			doc = nd
		}
		return jsonMarshalMySQL(doc), nil
	}
	if (len(args)-1)%2 != 0 {
		return nil, fmt.Errorf("%s requires path/value pairs", name)
	}
	for i := 1; i+1 < len(args); i += 2 {
		val := jsonArgValue(ctx, fc, i+1, args[i+1])
		nd, _, err := jsonMutateSQLValue(doc, stringSQL(args[i]), val, mode)
		if err != nil {
			return nil, err
		}
		doc = nd
	}
	return jsonMarshalMySQL(doc), nil
}

func jsonMergeSQL(args []any, patch bool, funcName string) (any, error) {
	if len(args) < 2 {
		return nil, fmt.Errorf("JSON merge requires at least 2 arguments")
	}
	acc, err := parseJSONDocArg(stringSQL(args[0]), funcName, 1)
	if err != nil {
		return nil, err
	}
	for i, a := range args[1:] {
		next, err := parseJSONDocArg(stringSQL(a), funcName, i+2)
		if err != nil {
			return nil, err
		}
		acc = jsonMergeValues(acc, next, patch)
	}
	return jsonMarshalMySQL(acc), nil
}

func jsonMergeValues(a, b any, patch bool) any {
	am, aok := a.(map[string]any)
	bm, bok := b.(map[string]any)
	if aok && bok {
		out := map[string]any{}
		for k, v := range am {
			out[k] = v
		}
		for k, v := range bm {
			if patch && v == nil {
				delete(out, k)
				continue
			}
			if old, ok := out[k]; ok {
				out[k] = jsonMergeValues(old, v, patch)
			} else {
				out[k] = v
			}
		}
		return out
	}
	if aa, ok := a.([]any); ok {
		if ba, ok := b.([]any); ok && !patch {
			return append(append([]any{}, aa...), ba...)
		}
		return b
	}
	if patch {
		return b
	}
	return []any{a, b}
}

func crc32SQL(data []byte) uint32 {
	var crc uint32 = 0xffffffff
	for _, b := range data {
		crc ^= uint32(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ 0xedb88320
			} else {
				crc >>= 1
			}
		}
	}
	return ^crc
}

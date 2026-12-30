package mkddb

import "context"

type queryBudget struct {
	ctx context.Context
	n   uint64
}

// check cancels long-running scans/joins in bounded increments. It is called
// from hot loops; most calls are just an increment and a bit test.
func (b *queryBudget) check() error {
	if b == nil || b.ctx == nil {
		return nil
	}
	b.n++
	if b.n&255 != 0 {
		return nil
	}
	return b.ctx.Err()
}

func (ctx *evalCtx) checkBudgetNow() error {
	if ctx == nil || ctx.budget == nil || ctx.budget.ctx == nil {
		return nil
	}
	return ctx.budget.ctx.Err()
}

func (ctx *evalCtx) checkBudget() error {
	if ctx == nil || ctx.budget == nil {
		return nil
	}
	return ctx.budget.check()
}

func checkQueryContext(ctx context.Context, n *uint64) error {
	if ctx == nil {
		return nil
	}
	*n++
	if *n&255 != 0 {
		return nil
	}
	return ctx.Err()
}

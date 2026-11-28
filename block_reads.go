package chunkdb

import "context"

func blockPage2D(bounds BlockRange, options AreaPageOptions) areaPageRequest {
	request := areaPage2D(bounds.X0, bounds.Y0, bounds.X1, bounds.Y1, nil, options)
	request.blocks = true
	return request
}

func blockPage3D(bounds BlockRange3D, options AreaPageOptions3D) areaPageRequest {
	request := areaPage3D(bounds.X0, bounds.Y0, bounds.Z0, bounds.X1, bounds.Y1, bounds.Z1, nil, options)
	request.blocks = true
	return request
}

// GetBlocksPage reads one GET BLOCKS page. Bounds are in block coordinates;
// the returned chunks and cursor use chunk coordinates. Presence is clipped
// to the bounds and to the optional Where condition.
func (c *Client) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return areaPageAs2D(getAreaPage(ctx, c, table, blockPage2D(bounds, options), columns))
}

// GetBlocksPage3D is [Client.GetBlocksPage] for a three-dimensional table.
func (c *Client) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return getAreaPage(ctx, c, table, blockPage3D(bounds, options), columns)
}

// GetBlocksPage reads a clipped page within the transaction.
func (tx *Tx) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return areaPageAs2D(getAreaPage(ctx, tx, table, blockPage2D(bounds, options), columns))
}

// GetBlocksPage3D reads a three-dimensional clipped page within the transaction.
func (tx *Tx) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return getAreaPage(ctx, tx, table, blockPage3D(bounds, options), columns)
}

// GetBlocksPage runs [Client.GetBlocksPage] on a leased client.
func (p *Pool) GetBlocksPage(ctx context.Context, table string, bounds BlockRange, options AreaPageOptions, columns ...string) (AreaPage, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage, error) {
		return c.GetBlocksPage(ctx, table, bounds, options, columns...)
	})
}

// GetBlocksPage3D runs [Client.GetBlocksPage3D] on a leased client.
func (p *Pool) GetBlocksPage3D(ctx context.Context, table string, bounds BlockRange3D, options AreaPageOptions3D, columns ...string) (AreaPage3D, error) {
	return withPooledTableClient(ctx, p, table, func(ctx context.Context, c *Client) (AreaPage3D, error) {
		return c.GetBlocksPage3D(ctx, table, bounds, options, columns...)
	})
}

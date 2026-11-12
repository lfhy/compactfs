package files

import "context"

// Attribute names use byte fields on the wire, preserving non-UTF8 names.
func (c *Client) GetXattr(ctx context.Context, inode uint64, name string) ([]byte, error) {
	r, err := c.call(ctx, "getxattr", request{Inode: inode, XattrName: []byte(name)})
	return r.XattrValue, err
}

func (c *Client) ListXattr(ctx context.Context, inode uint64) ([]byte, error) {
	r, err := c.call(ctx, "listxattr", request{Inode: inode})
	return r.XattrValue, err
}

func (c *Client) SetXattr(ctx context.Context, inode uint64, name string, value []byte, flags uint32) error {
	_, err := c.call(ctx, "setxattr", request{Inode: inode, XattrName: []byte(name), XattrValue: value, XattrFlags: flags})
	return err
}

func (c *Client) RemoveXattr(ctx context.Context, inode uint64, name string) error {
	_, err := c.call(ctx, "removexattr", request{Inode: inode, XattrName: []byte(name)})
	return err
}

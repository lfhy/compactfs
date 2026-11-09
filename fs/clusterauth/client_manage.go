package clusterauth

import "context"

func (c *Client) Catalog(ctx context.Context) ([]NamespacePolicy, error) {
	var result []NamespacePolicy
	err := c.call(ctx, "catalog.list", struct{}{}, &result)
	return result, err
}
func (c *Client) CreateNamespace(ctx context.Context, p NamespacePolicy) (NamespacePolicy, error) {
	var result NamespacePolicy
	err := c.call(ctx, "namespace.create", p, &result)
	return result, err
}
func (c *Client) UpdateNamespace(ctx context.Context, p NamespacePolicy) (NamespacePolicy, error) {
	var result NamespacePolicy
	err := c.call(ctx, "namespace.update", p, &result)
	return result, err
}
func (c *Client) DisableNamespace(ctx context.Context, id string) error {
	return c.call(ctx, "namespace.disable", namespaceRequest{ID: id}, &struct{}{})
}
func (c *Client) CreateKey(ctx context.Context, q KeyRequest) (CreatedCredential, error) {
	var result CreatedCredential
	err := c.call(ctx, "key.create", q, &result)
	return result, err
}
func (c *Client) ListKeys(ctx context.Context, id string) ([]CredentialInfo, error) {
	var result []CredentialInfo
	err := c.call(ctx, "key.list", namespaceRequest{ID: id}, &result)
	return result, err
}
func (c *Client) DisableKey(ctx context.Context, ak string) error {
	return c.call(ctx, "key.disable", keyRequest{AccessKeyID: ak}, &struct{}{})
}
func (c *Client) DeleteKey(ctx context.Context, ak string) error {
	return c.call(ctx, "key.delete", keyRequest{AccessKeyID: ak}, &struct{}{})
}
func (c *Client) RotateKey(ctx context.Context, ak string) (CreatedCredential, error) {
	var result CreatedCredential
	err := c.call(ctx, "key.rotate", keyRequest{AccessKeyID: ak}, &result)
	return result, err
}
func (c *Client) Revocations(ctx context.Context, since uint64) ([]Revocation, error) {
	var result []Revocation
	err := c.call(ctx, "revocation.list", revocationRequest{Since: since}, &result)
	return result, err
}

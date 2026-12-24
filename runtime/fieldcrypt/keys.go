package fieldcrypt

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"errors"
	"fmt"
	"net/http"
	"time"

	"kontor/runtime"
	"kontor/runtime/identity"
)

// requestLimit bounds a call to Vault.
const requestLimit = 5 * time.Second

// yearKey names a key of Vault that encrypts data keys.
type yearKey struct {
	service, class, tenant string
	year                   int
}

func (k yearKey) String() string {
	return fmt.Sprintf("%s.%s.%s.%d", k.service, k.class, k.tenant, k.year)
}

// wrappedKey is a data key as a value carries it.
type wrappedKey struct {
	yearKey
	wrapped string
}

// create returns the data key that encrypts at present under a year key.
func (k *Keys) create(ctx context.Context, key yearKey) (*dataKey, error) {
	return k.current.get(ctx, key, func(ctx context.Context) (*dataKey, error) {
		var answer struct {
			Plaintext  []byte `json:"plaintext"`
			Ciphertext string `json:"ciphertext"`
		}
		if err := k.request(ctx, "create", key, "transit/datakey/plaintext/"+key.String(), struct{}{}, &answer); err != nil {
			return nil, err
		}
		data, err := newDataKey(answer.Plaintext, answer.Ciphertext)
		if err != nil {
			return nil, err
		}
		k.opened.put(wrappedKey{key, data.wrapped}, data)
		return data, nil
	})
}

// open returns the data key of a stored value.
func (k *Keys) open(ctx context.Context, key wrappedKey) (*dataKey, error) {
	return k.opened.get(ctx, key, func(ctx context.Context) (*dataKey, error) {
		var answer struct {
			Plaintext []byte `json:"plaintext"`
		}
		request := map[string]string{"ciphertext": key.wrapped}
		if err := k.request(ctx, "open", key.yearKey, "transit/decrypt/"+key.String(), request, &answer); err != nil {
			return nil, err
		}
		return newDataKey(answer.Plaintext, key.wrapped)
	})
}

func newDataKey(plain []byte, wrapped string) (*dataKey, error) {
	// AES accepts a shorter key as well.
	if len(plain) != 32 {
		return nil, fmt.Errorf("the data key has %d bytes", len(plain))
	}
	block, err := aes.NewCipher(plain)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, err
	}
	return &dataKey{aead, wrapped}, nil
}

// request calls Vault. Only the status 400 says that the year key or the data
// key is the cause. After every other failure the same call can succeed.
func (k *Keys) request(ctx context.Context, operation string, key yearKey, path string, request, answer any) error {
	ctx, finish := k.observe(ctx, operation, key)
	ctx, cancel := context.WithTimeout(ctx, requestLimit)
	defer cancel()
	err := k.write(ctx, path, request, answer)
	if err == nil {
		finish("ok")
		return nil
	}
	if refused, ok := errors.AsType[*identity.VaultError](err); ok && refused.Status == http.StatusBadRequest {
		finish("failed")
		return err
	}
	finish("unavailable")
	return &runtime.Unavailable{Component: "vault", Err: err}
}

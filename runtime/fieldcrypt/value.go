package fieldcrypt

import (
	"bytes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"strconv"
	"strings"
)

const (
	algorithm = "A256GCM"

	// The length of a content is hidden up to a multiple of block bytes. The
	// byte end marks where the content ends and the filling begins.
	block = 32
	end   = 0x80
)

var (
	errForm    = errors.New("the content is no encrypted value")
	errChanged = errors.New("the value was changed or belongs to another place")
)

// value is an encrypted value in its parts.
type value struct {
	service string
	year    int
	wrapped string
	content []byte
}

// seal encrypts a text under a data key of key and binds it to its place.
func seal(data *dataKey, key yearKey, place, text string) string {
	content := make([]byte, (len(text)/block+1)*block)
	copy(content, text)
	content[len(text)] = end
	sealed := data.aead.Seal(nil, nil, content, binding(key, place))
	return strings.Join([]string{
		algorithm, key.service, strconv.Itoa(key.year), data.wrapped, base64.RawURLEncoding.EncodeToString(sealed),
	}, ".")
}

func parse(text string) (value, error) {
	parts := strings.Split(text, ".")
	if len(parts) != 5 || parts[0] != algorithm {
		return value{}, errForm
	}
	year, err := strconv.ParseUint(parts[2], 10, 16)
	if err != nil {
		return value{}, errForm
	}
	content, err := base64.RawURLEncoding.DecodeString(parts[4])
	if err != nil {
		return value{}, errForm
	}
	return value{parts[1], int(year), parts[3], content}, nil
}

func (v value) open(data *dataKey, key yearKey, place string) (string, error) {
	content, err := data.aead.Open(nil, nil, v.content, binding(key, place))
	if err != nil {
		return "", errChanged
	}
	return string(content[:bytes.LastIndexByte(content, end)]), nil
}

// binding returns the additional data of a value. The length before each part
// keeps two different lists of parts from having the same bytes.
func binding(key yearKey, place string) []byte {
	var data []byte
	for _, part := range []string{algorithm, key.service, strconv.Itoa(key.year), key.tenant, key.class, place} {
		data = binary.AppendUvarint(data, uint64(len(part)))
		data = append(data, part...)
	}
	return data
}

// dataKey is a data key and its form in which only Vault can read it.
type dataKey struct {
	aead    cipher.AEAD
	wrapped string
}

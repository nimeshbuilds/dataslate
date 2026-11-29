package platform

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-jose/go-jose/v4"
)

func rsaPublicKeyWithModulusBits(bits int) *rsa.PublicKey {
	// 2^(bits-1) has BitLen() == bits, so this crafts a modulus at the cap
	// or just over it without generating a full key pair.
	return &rsa.PublicKey{N: new(big.Int).Lsh(big.NewInt(1), uint(bits-1)), E: 65537}
}

func TestGOJoseRSAModulusCap(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if key.N.BitLen() != 4096 {
		t.Fatalf("generated modulus is %d bits, want 4096", key.N.BitLen())
	}

	published := jose.JSONWebKey{Key: &key.PublicKey, KeyID: "test", Algorithm: "RS256", Use: "sig"}
	raw, err := published.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var parsed jose.JSONWebKey
	if err := parsed.UnmarshalJSON(raw); err != nil {
		t.Fatalf("4096-bit JWK parse failed: %v", err)
	}

	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.RS256, Key: key}, (&jose.SignerOptions{}).WithType("JWT").WithHeader("kid", "test"))
	if err != nil {
		t.Fatal(err)
	}
	obj, err := signer.Sign([]byte(`{"sub":"alice"}`))
	if err != nil {
		t.Fatal(err)
	}
	compact, err := obj.CompactSerialize()
	if err != nil {
		t.Fatal(err)
	}
	verified, err := jose.ParseSigned(compact, []jose.SignatureAlgorithm{jose.RS256})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := verified.Verify(parsed.Key)
	if err != nil || string(payload) != `{"sub":"alice"}` {
		t.Fatalf("4096-bit JWS verify failed: %v %s", err, payload)
	}

	oversized := jose.JSONWebKey{Key: rsaPublicKeyWithModulusBits(4104), KeyID: "oversize", Algorithm: "RS256", Use: "sig"}
	if n := oversized.Key.(*rsa.PublicKey).N.BitLen(); n != 4104 {
		t.Fatalf("crafted modulus is %d bits, want 4104", n)
	}
	rawOversize, err := oversized.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var rejected jose.JSONWebKey
	err = rejected.UnmarshalJSON(rawOversize)
	if err == nil || !strings.Contains(err.Error(), "go-jose/go-jose: invalid RSA key, modulus too large") {
		t.Fatalf("expected modulus too large error, got %v", err)
	}

	claims := map[string]any{"iss": "https://issuer.example", "sub": "alice", "aud": "dataslate-api", "exp": time.Now().Add(time.Hour).Unix(), "iat": time.Now().Unix(), "token_use": "access", "dataslate_workspaces": map[string]string{"default": "editor"}}
	token := signToken(t, key, claims)

	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{published}})
	}))
	defer jwks.Close()
	auth := &JWTAuth{verifier: oidc.NewVerifier("https://issuer.example", oidc.NewRemoteKeySet(context.Background(), jwks.URL), &oidc.Config{ClientID: "dataslate-api", SupportedSigningAlgs: []string{oidc.RS256}})}
	p, err := auth.Authenticate(context.Background(), "Bearer "+token)
	if err != nil || p.Subject != "alice" {
		t.Fatalf("4096-bit JWTAuth failed: %v", err)
	}

	// go-oidc fails the entire JWKS load when any key returns a non-ErrUnsupportedKeyType
	// parse error, including "modulus too large". A mixed set is therefore rejected too.
	for name, keys := range map[string][]jose.JSONWebKey{"oversized-only": {oversized}, "mixed-with-valid-4096": {published, oversized}} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(jose.JSONWebKeySet{Keys: keys})
			}))
			t.Cleanup(server.Close)
			blocked := &JWTAuth{verifier: oidc.NewVerifier("https://issuer.example", oidc.NewRemoteKeySet(context.Background(), server.URL), &oidc.Config{ClientID: "dataslate-api", SupportedSigningAlgs: []string{oidc.RS256}})}
			if _, err := blocked.Authenticate(context.Background(), "Bearer "+token); err == nil {
				t.Fatal("JWTAuth accepted a token after a JWKS RSA key exceeded the 4096-bit cap")
			}
		})
	}
}

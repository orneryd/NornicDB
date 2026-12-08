package auth

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"math/big"
)

const defaultAccountJWTMinRSABits = 3072

// Account keys use base64url SPKI, with raw Ed25519 retained for existing records.
func (a *Authenticator) accountJWTPublicKey(encoded string) crypto.PublicKey {
	if len(encoded) > base64.RawURLEncoding.EncodedLen(4096) {
		return nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != encoded {
		return nil
	}
	if len(raw) == ed25519.PublicKeySize {
		return ed25519.PublicKey(raw)
	}
	key, err := x509.ParsePKIXPublicKey(raw)
	if err != nil {
		return nil
	}
	switch key := key.(type) {
	case *mldsa.PublicKey, ed25519.PublicKey:
		return key
	case *ecdsa.PublicKey:
		if key.Curve == elliptic.P256() {
			return key
		}
	case *rsa.PublicKey:
		if !a.config.AccountJWTDenyRSA && key.N.BitLen() >= a.config.AccountJWTMinRSABits && key.N.BitLen() <= 8192 && key.E >= 65537 && key.E%2 != 0 {
			return key
		}
	}
	return nil
}

// Bind the declared JWS algorithm to the registered key type and parameters.
func verifyAccountJWTSignature(key crypto.PublicKey, algorithm string, message, signature []byte) bool {
	switch key := key.(type) {
	case *mldsa.PublicKey:
		return algorithm == key.Parameters().String() && mldsa.Verify(key, message, signature, nil) == nil
	case ed25519.PublicKey:
		return (algorithm == "Ed25519" || algorithm == "EdDSA") && ed25519.Verify(key, message, signature)
	case *ecdsa.PublicKey:
		if algorithm != "ES256" || len(signature) != 64 {
			return false
		}
		digest := sha256.Sum256(message)
		return ecdsa.Verify(key, digest[:], new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:]))
	case *rsa.PublicKey:
		digest := sha256.Sum256(message)
		switch algorithm {
		case "PS256":
			return rsa.VerifyPSS(key, crypto.SHA256, digest[:], signature, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash}) == nil
		case "RS256":
			return rsa.VerifyPKCS1v15(key, crypto.SHA256, digest[:], signature) == nil
		}
	}
	return false
}

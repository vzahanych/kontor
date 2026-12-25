# Logs in to Vault with the service account token of the pod, has the request
# signed and writes the private key with the certificate and its chain to one
# file.
set -eu
umask 077

VAULT_TOKEN=$(vault write -field=token auth/kubernetes/login role="$IDENTITY" jwt=@/var/run/secrets/vault/token)
export VAULT_TOKEN
{
  cat /certificate/key.pem
  vault write -field=certificate "pki/sign/$IDENTITY" csr=@/certificate/request.pem format=pem_bundle
} > /certificate/bundle.pem

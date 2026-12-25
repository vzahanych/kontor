# Makes the private key of the identity and the request that Vault signs, so
# the key never leaves the pod.
set -eu
umask 077

openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out /certificate/key.pem
openssl req -new -key /certificate/key.pem -subj "/CN=$IDENTITY" -out /certificate/request.pem

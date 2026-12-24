# expect <description> <command>: the command has to succeed.
expect() {
  description=$1
  shift
  if "$@"; then
    echo "ok    $description"
  else
    echo "FAIL  $description"
    failed=1
  fi
}

# refuse <description> <command>: the command has to fail.
refuse() {
  description=$1
  shift
  if "$@"; then
    echo "FAIL  $description"
    failed=1
  else
    echo "ok    $description"
  fi
}

failed=0

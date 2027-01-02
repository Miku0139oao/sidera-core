#!/usr/bin/env bash
# Signs DEB or RPM packages with the key from GPG_KEY, GPG_KEY_ID and
# GPG_PASSPHRASE. The secrets stay out of command lines and shell traces.
set -euo pipefail
set +x

kind="$1"
shift

if [[ -z "${GPG_KEY:-}" ]]; then
  echo "GPG signing secrets are not configured; leaving ${kind} packages unsigned." >&2
  exit 0
fi

umask 077
passphrase_file="$(mktemp)"
trap 'rm -f "$passphrase_file"' EXIT
printf '%s\n' "${GPG_PASSPHRASE:-}" > "$passphrase_file"
gpg_options="--pinentry-mode loopback --passphrase-file $passphrase_file"

rm -rf "$HOME/.gnupg"
# shellcheck disable=SC2086 # the options are meant to be split
printf '%s\n' "$GPG_KEY" | gpg --batch $gpg_options --import

case "$kind" in
  deb)
    debsigs --sign=origin -k "$GPG_KEY_ID" --gpgopts "$gpg_options" "$@"
    ;;
  rpm)
    printf '%s\n' "%_gpg_name $GPG_KEY_ID" "%_gpg_sign_cmd_extra_args $gpg_options" > "$HOME/.rpmmacros"
    rpmsign --addsign "$@"
    ;;
  *)
    echo "unknown package kind: $kind" >&2
    exit 1
    ;;
esac

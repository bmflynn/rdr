#!/usr/bin/env bash
set -euo pipefail

BUILDDIR=$PWD/build
DISTDIR=$PWD/dist

rm -rf $BUILDDIR
mkdir -p $BUILDDIR
rm -rf $DISTDIR
mkdir -p $DISTDIR

# Build saving the name of the output
binary=$(
  cargo build -r --message-format=json |
    jq -r '.|select(.target.name=="rdr")|select(.reason=="compiler-artifact")|select(.target.kind[]=="bin")|.executable'
)

echo "Binary $binary"
# Get version from cargo metadata
version=v$(
  cargo metadata \
    --format-version=1 \
    --no-deps |
    jq -r '.packages[]|select(.name=="rdr")|.version'
)
echo "Version ${version}"

mkdir $BUILDDIR/bin/
rsync $binary $BUILDDIR/bin/
rsync LICENSE* $BUILDDIR/
rsync README.md $BUILDDIR/
rsync CHANGELOG.md $BUILDDIR/

ARDIR=$DISTDIR/rdr_${version}
mkdir -p $ARDIR
rsync -a $BUILDDIR/ $ARDIR/

tar -czf ${DISTDIR}/rdr_${version}_linux-amd64.tar.gz -C $(dirname $ARDIR) $(basename $ARDIR)

#!/usr/bin/env bash
# Stage only Bazel's reusable cache entries after its server has stopped.
set -euo pipefail
export LC_ALL=C

fail() { echo "ci-cache: $*" >&2; exit 1; }

# Input paths must not contain traversal, even when they would resolve inside a root.
path_ok() {
  [[ -n $1 && /$1/ != */../* && /$1/ != */./* ]] || fail "invalid path: $1"
}

canonical() {
  local path=$1
  path_ok "$path"
  while [[ $path != / && $path == */ ]]; do path=${path%/}; done
  [[ ! -L $path ]] || fail "symlink root: $path"
  realpath -m -- "$path"
}

separate() {
  local a=$1 b=$2
  [[ $a != / && $b != / ]] || fail 'cache paths must not be filesystem root'
  [[ $a != "$b" && $a != "$b"/* && $b != "$a"/* ]] || fail "overlapping paths: $a and $b"
}

fresh_destination() {
  local dest=$1
  if [[ -e $dest ]]; then
    [[ -d $dest ]] || fail "destination is not a directory: $dest"
    [[ -z $(find "$dest" -mindepth 1 -print -quit) ]] || fail "destination is not empty: $dest"
  else
    mkdir -p -- "$dest"
  fi
  mkdir -p -- "$dest/disk" "$dest/repository/content_addressable"
}

# Sets kind to ac, cas, repo, or dir for a permitted staging path.
classify() {
  local path=$1 type=$2 prefix hash
  kind=
  if [[ $type == d ]]; then
    if [[ $path == disk || $path == repository || $path == repository/content_addressable || $path == repository/content_addressable/sha256 || $path =~ ^repository/content_addressable/sha256/[0-9a-f]{64}$ || $path =~ ^disk/([a-z0-9]+/)?(ac|cas)(/[0-9a-f]{2})?$ || $path =~ ^disk/[a-z0-9]+$ ]]; then
      kind=dir
    fi
  elif [[ $type == f ]]; then
    if [[ $path =~ ^disk/([a-z0-9]+/)?(ac|cas)/([0-9a-f]{2})/([0-9a-f]{64})$ ]]; then
      kind=${BASH_REMATCH[2]}; prefix=${BASH_REMATCH[3]}; hash=${BASH_REMATCH[4]}
      [[ ${hash:0:2} == "$prefix" ]] || kind=
    elif [[ $path =~ ^repository/content_addressable/sha256/[0-9a-f]{64}/(file|id-[^/]+)$ ]]; then
      kind=repo
    fi
  fi
}

# Validate every entry, including directories and special files, before copying.
validate_tree() {
  local root=$1 item rel type
  [[ -d $root && ! -L $root ]] || fail "invalid source directory: $root"
  find "$root" -mindepth 1 -print0 >"$scratch/entries"
  while IFS= read -r -d '' item; do
    rel=${item#"$root"/}
    if [[ -L $item ]]; then fail "symlink in cache: $item"
    elif [[ -d $item ]]; then type=d
    elif [[ -f $item ]]; then type=f
    else fail "non-regular cache entry: $item"
    fi
    classify "$rel" "$type"
    [[ -n $kind ]] || fail "unknown cache path: $item"
    [[ $kind != repo || ${rel##*/} == file || -f ${item%/*}/file ]] || fail "repository marker without payload: $item"
  done <"$scratch/entries"
}

copy_file() {
  local src=$1 dst=$2
  mkdir -p -- "${dst%/*}"
  cp -p -- "$src" "$dst"
}

validate_manifest() {
  local manifest=$1 rel=
  [[ -f $manifest && ! -L $manifest ]] || fail "invalid manifest: $manifest"
  while IFS= read -r -d '' rel; do
    [[ -n $rel && $rel != /* ]] || fail "invalid manifest entry: $rel"
    path_ok "$rel"
    classify "$rel" f
    [[ -n $kind ]] || fail "invalid manifest entry: $rel"
    printf '%s\0' "$rel"
  done <"$manifest"
  [[ -z $rel ]] || fail 'unterminated manifest entry'
}

# Missing entries are cache misses; other unexpected path types are errors.
selected_file() {
  local rel=$2 item=$1 component
  while [[ $rel == */* ]]; do
    component=${rel%%/*}; rel=${rel#*/}
    item=$item/$component
    [[ ! -L $item ]] || fail "symlink in cache: $item"
    [[ -e $item ]] || return 1
    [[ -d $item ]] || fail "not a directory: $item"
  done
  item=$item/$rel
  [[ ! -L $item ]] || fail "symlink in cache: $item"
  [[ -e $item ]] || return 1
  [[ -f $item ]] || fail "non-regular cache entry: $item"
}

scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT

case ${1-} in
  export)
    (( $# >= 5 && $# <= 7 )) || fail 'usage: export DISK_CACHE REPOSITORY_CACHE EPOCH DESTINATION [USED_MANIFEST [RESTORED_MANIFEST]]'
    [[ $4 =~ ^[0-9]+$ ]] || fail 'epoch must be a nonnegative integer'
    epoch=$4
    disk=$(canonical "$2"); repo=$(canonical "$3"); dest=$(canonical "$5")
    separate "$dest" "$disk"; separate "$dest" "$repo"
    used=
    : >"$scratch/base"
    if (( $# >= 6 )); then
      used=$(canonical "$6")
      separate "$used" "$dest"; separate "$used" "$disk"; separate "$used" "$repo"
      [[ ! -e $used || -f $used ]] || fail "invalid used manifest destination: $used"
    fi
    if (( $# == 7 )) && [[ -n $7 ]]; then
      base=$(canonical "$7")
      separate "$dest" "$base"; separate "$used" "$base"
      # Validate the entire restored set before creating any output. Only a
      # restored payload, not an isolated marker, covers a repository checksum.
      validate_manifest "$base" >"$scratch/restored"
      while IFS= read -r -d '' rel; do
        classify "$rel" f
        if [[ $kind != repo || ${rel##*/} == file ]]; then
          printf '%s\0' "$rel" >>"$scratch/base"
        fi
      done <"$scratch/restored"
    fi
    : >"$scratch/used"
    : >"$scratch/units"
    if [[ -e $disk ]]; then
      [[ -d $disk ]] || fail "not a directory: $disk"
      find "$disk" -type f -printf '%T@ %p\0' >"$scratch/files"
      while IFS= read -r -d '' entry; do
        timestamp=${entry%% *}; file=${entry#* }; rel=${file#"$disk"/}
        [[ $timestamp != -* ]] || continue
        classify "disk/$rel" f
        [[ $kind == ac || $kind == cas ]] || continue
        (( 10#${timestamp%%.*} >= 10#$epoch )) || continue
        printf '%s\0' "disk/$rel" >>"$scratch/used"
        printf '%s\0' "disk/$rel" >>"$scratch/units"
      done <"$scratch/files"
    fi
    if [[ -e $repo ]]; then
      [[ -d $repo ]] || fail "not a directory: $repo"
      find "$repo" -type f -printf '%T@ %p\0' >"$scratch/files"
      while IFS= read -r -d '' entry; do
        timestamp=${entry%% *}; file=${entry#* }; rel=${file#"$repo"/}
        [[ $timestamp != -* ]] || continue
        [[ $rel =~ ^content_addressable/sha256/[0-9a-f]{64}/file$ ]] || continue
        (( 10#${timestamp%%.*} >= 10#$epoch )) || continue
        printf '%s\0' "repository/$rel" >>"$scratch/used"
        printf '%s\0' "repository/$rel" >>"$scratch/units"
        dir=${file%/*}
        find "$dir" -mindepth 1 -maxdepth 1 -type f -name 'id-?*' -print0 >"$scratch/markers"
        while IFS= read -r -d '' marker; do
          printf '%s\0' "repository/${rel%/*}/${marker##*/}" >>"$scratch/used"
        done <"$scratch/markers"
      done <"$scratch/files"
    fi
    sort -zu "$scratch/used" -o "$scratch/used"
    sort -zu "$scratch/units" -o "$scratch/units"
    sort -zu "$scratch/base" -o "$scratch/base"
    comm -z -23 "$scratch/units" "$scratch/base" >"$scratch/delta"
    fresh_destination "$dest"
    # Copy only new units; the complete used set also names restored inputs.
    while IFS= read -r -d '' rel; do
      if [[ $rel == disk/* ]]; then
        copy_file "$disk/${rel#disk/}" "$dest/$rel"
      else
        file=$repo/${rel#repository/}
        copy_file "$file" "$dest/$rel"
        dir=${file%/*}
        find "$dir" -mindepth 1 -maxdepth 1 -type f -name 'id-?*' -print0 >"$scratch/markers"
        while IFS= read -r -d '' marker; do
          copy_file "$marker" "$dest/${rel%/*}/${marker##*/}"
        done <"$scratch/markers"
      fi
    done <"$scratch/delta"
    # Replace the output rather than overwriting a possible hardlink to inputs.
    if [[ -n $used ]]; then mv -- "$scratch/used" "$used"; fi
    ;;
  manifest)
    (( $# == 3 )) || fail 'usage: manifest DISK_CACHE REPOSITORY_CACHE'
    disk=$(canonical "$2"); repo=$(canonical "$3")
    [[ $disk != / && $repo != / ]] || fail 'cache paths must not be filesystem root'
    : >"$scratch/manifest"
    if [[ -e $disk ]]; then
      [[ -d $disk ]] || fail "not a directory: $disk"
      find "$disk" -type f -print0 >"$scratch/files"
      while IFS= read -r -d '' file; do
        rel=disk/${file#"$disk"/}
        classify "$rel" f
        [[ $kind == ac || $kind == cas ]] || continue
        printf '%s\0' "$rel" >>"$scratch/manifest"
      done <"$scratch/files"
    fi
    if [[ -e $repo ]]; then
      [[ -d $repo ]] || fail "not a directory: $repo"
      find "$repo" -type f -print0 >"$scratch/files"
      while IFS= read -r -d '' file; do
        rel=repository/${file#"$repo"/}
        classify "$rel" f
        [[ $kind == repo && -f ${file%/*}/file && ! -L ${file%/*}/file ]] || continue
        printf '%s\0' "$rel" >>"$scratch/manifest"
      done <"$scratch/files"
    fi
    sort -zu "$scratch/manifest"
    ;;
  counts)
    (( $# == 2 )) || fail 'usage: counts MANIFEST'
    validate_manifest "$2" >"$scratch/manifest"
    ac=0 cas=0 archives=0
    while IFS= read -r -d '' rel; do
      case $rel in
        repository/*/file) archives=$((archives + 1)) ;;
        disk/ac/* | disk/*/ac/*) ac=$((ac + 1)) ;;
        disk/cas/* | disk/*/cas/*) cas=$((cas + 1)) ;;
      esac
    done <"$scratch/manifest"
    printf 'AC=%d CAS=%d repository archives=%d\n' "$ac" "$cas" "$archives"
    ;;
  select)
    # Manifests are NUL-delimited staging-relative paths; repository checksums
    # are selected as complete payload-and-marker units, independent of mtime.
    (( $# == 5 )) || fail 'usage: select DISK_CACHE REPOSITORY_CACHE MANIFEST DESTINATION'
    disk=$(canonical "$2"); repo=$(canonical "$3")
    manifest=$(canonical "$4"); dest=$(canonical "$5")
    separate "$disk" "$repo"
    separate "$dest" "$disk"; separate "$dest" "$repo"; separate "$dest" "$manifest"
    validate_manifest "$manifest" >"$scratch/manifest"
    sort -zu "$scratch/manifest" -o "$scratch/manifest"
    for root in "$disk" "$repo"; do
      [[ ! -e $root || -d $root ]] || fail "not a directory: $root"
    done
    : >"$scratch/selected"
    : >"$scratch/checksums"
    while IFS= read -r -d '' rel; do
      classify "$rel" f
      if [[ $kind == repo ]]; then
        selected_file "$repo" "${rel#repository/}" || :
        printf '%s\0' "${rel%/*}" >>"$scratch/checksums"
      elif selected_file "$disk" "${rel#disk/}"; then
        printf '%s\0' "$rel" >>"$scratch/selected"
      fi
    done <"$scratch/manifest"
    sort -zu "$scratch/checksums" -o "$scratch/checksums"
    while IFS= read -r -d '' rel; do
      # Select the checksum atomically, even if the manifest names only a marker.
      selected_file "$repo" "${rel#repository/}/file" || continue
      dir=$repo/${rel#repository/}
      find "$dir" -mindepth 1 -maxdepth 1 -print0 >"$scratch/markers"
      while IFS= read -r -d '' file; do
        entry=$rel/${file##*/}
        classify "$entry" f
        [[ $kind == repo ]] || fail "unknown cache path: $file"
        [[ ! -L $file && -f $file ]] || fail "non-regular cache entry: $file"
        printf '%s\0' "$entry" >>"$scratch/selected"
      done <"$scratch/markers"
    done <"$scratch/checksums"
    # Nothing in the destination is touched until every record and source is safe.
    fresh_destination "$dest"
    sort -zu "$scratch/selected" -o "$scratch/selected"
    while IFS= read -r -d '' rel; do
      if [[ $rel == disk/* ]]; then source=$disk/${rel#disk/}
      else source=$repo/${rel#repository/}
      fi
      copy_file "$source" "$dest/$rel"
    done <"$scratch/selected"
    ;;
  subtract)
    (( $# == 3 )) || fail 'usage: subtract STAGING BASE_MANIFEST'
    dest=$(canonical "$2"); base=$(canonical "$3")
    separate "$dest" "$base"
    validate_manifest "$base" >"$scratch/base"
    validate_tree "$dest"
    sort -zu "$scratch/base" -o "$scratch/base"
    find "$dest" -type f -printf '%P\0' | sort -z >"$scratch/staged"
    comm -z -12 "$scratch/staged" "$scratch/base" >"$scratch/shared"
    while IFS= read -r -d '' rel; do
      classify "$rel" f
      if [[ $kind == ac || $kind == cas ]]; then
        rm -- "$dest/$rel"
      elif [[ $kind == repo && ${rel##*/} == file ]]; then
        # A base payload covers the entire checksum, including new markers.
        rm -r -- "${dest:?}/${rel%/*}"
      fi
    done <"$scratch/shared"
    if [[ -d $dest/disk ]]; then
      find "$dest/disk" -depth -mindepth 1 -type d -empty -delete
    fi
    if [[ -d $dest/repository/content_addressable ]]; then
      find "$dest/repository/content_addressable" -depth -mindepth 1 -type d -empty -delete
    fi
    mkdir -p -- "$dest/disk" "$dest/repository/content_addressable"
    ;;
  merge|overlay)
    policy=$1
    (( $# >= 3 )) || fail "usage: $policy DESTINATION SOURCE..."
    dest=$(canonical "$2"); shift 2
    sources=()
    for source in "$@"; do
      source=$(canonical "$source")
      separate "$dest" "$source"
      validate_tree "$source"
      sources+=("$source")
    done
    fresh_destination "$dest"
    declare -A owners=()
    # Lexical order makes equal-mtime action collisions independent of argument order.
    printf '%s\0' "${sources[@]}" | sort -z >"$scratch/sources"
    while IFS= read -r -d '' source; do
      find "$source" -type f -print0 >"$scratch/files"
      while IFS= read -r -d '' file; do
        rel=${file#"$source"/}; target=$dest/$rel
        classify "$rel" f
        if [[ -e $target ]]; then
          if [[ $kind == ac && $policy == merge ]]; then
            [[ $file -nt $target ]] || continue
          else
            cmp -s -- "$file" "$target" || fail "conflicting cache entry: $rel (${owners[$rel]} and $source)"
            [[ $file -nt $target ]] || continue
          fi
        fi
        copy_file "$file" "$target"
        owners[$rel]=$source
      done <"$scratch/files"
    done <"$scratch/sources"
    ;;
  limit)
    # Evicts units until the compressed stage fits, lowest value density first: the jobs that used
    # the unit, times the seconds its loss costs them, per compressed byte. An action result and its
    # blobs cost the execution time the result records (ci_cache_cost.py); a repository archive costs
    # the time to download its bytes again at fetch_bytes_per_second, the rate of the Zig tarball
    # from ziglang.org on a healthy day (53.7 MB in 4.05 s). Extraction is not counted: a cache hit
    # extracts the same archive, which a cold and a warm lint measured at 15.8 s and 17.0 s.
    # USES is a NUL-delimited `<count> <manifest path>` record per unit, the number of jobs that
    # used it; a unit it does not name counts as one. Ties go to the oldest.
    fetch_bytes_per_second=13000000
    shift
    uses=
    if [[ ${1-} == --uses ]]; then
      (( $# >= 2 )) || fail 'usage: limit [--uses USES] DESTINATION MAX_COMPRESSED_BYTES [ARCHIVE]'
      uses=$(canonical "$2")
      [[ -f $uses && ! -L $uses ]] || fail "invalid use counts: $uses"
      shift 2
    fi
    (( $# == 2 || $# == 3 )) || fail 'usage: limit [--uses USES] DESTINATION MAX_COMPRESSED_BYTES [ARCHIVE]'
    if [[ ! $2 =~ ^[0-9]+$ ]] || ! (( 10#$2 > 0 )); then
      fail 'limit must be a positive integer'
    fi
    max=$((10#$2)); dest=$(canonical "$1")
    archive=
    if (( $# == 3 )); then
      archive=$(canonical "$3")
      separate "$dest" "$archive"
      [[ ! -e $archive ]] || fail "archive already exists: $archive"
    fi
    declare -A jobs=()
    if [[ -n $uses ]]; then
      while IFS= read -r -d '' record; do
        [[ $record =~ ^\ *([0-9]+)\ ([^[:space:]]+)$ ]] || fail "invalid use count record: $record"
        jobs[${BASH_REMATCH[2]}]=${BASH_REMATCH[1]}
      done <"$uses"
    fi
    validate_tree "$dest"
    measure() {
      tar -C "$dest" -cf - . | zstd -q -3 -T0 -o "$scratch/cache.zst" -f
      bytes=$(wc -c <"$scratch/cache.zst")
    }
    # The bytes a unit adds to the stream, measured alone: the stage's own ratio would misjudge
    # archives, which are already compressed, against the action results around them.
    unit_bytes() {
      if [[ -d $1 ]]; then tar -C "$1" -cf - . | zstd -q -3 | wc -c
      else zstd -q -3 -c -- "$1" | wc -c
      fi
    }
    # Writes `<density>\t<mtime>\t<bytes>\t<unit>` records, a repository checksum being one unit,
    # in eviction order. Density is microseconds saved per million bytes, an integer.
    describe_unit() {
      local seconds_micros=$1 key=$2 unit=$3 mtime_file=$4 size
      size=$(unit_bytes "$unit")
      printf '%s\t%s\t%s\t%s\0' \
        $(( ${jobs[$key]:-1} * seconds_micros * 1000000 / (size > 0 ? size : 1) )) \
        "$(stat -c %Y -- "$mtime_file")" "$size" "$unit"
    }
    order_units() {
      local seconds path unit
      : >"$scratch/units"
      if [[ -d $dest/disk ]]; then
        python3 -I "${BASH_SOURCE[0]%/*}/ci_cache_cost.py" "$dest/disk" >"$scratch/priced"
        while IFS=$'\t' read -r -d '' seconds path; do
          describe_unit $(( 10#${seconds/./} )) "$path" "$dest/$path" "$dest/$path" >>"$scratch/units"
        done <"$scratch/priced"
      fi
      if [[ -d $dest/repository/content_addressable ]]; then
        find "$dest/repository/content_addressable" -type f -name file -printf '%h\0' >"$scratch/checksums"
        while IFS= read -r -d '' unit; do
          size=$(unit_bytes "$unit")
          path=${unit#"$dest"/}
          # Seconds per byte is the constant 1 / rate, whatever the archive's size.
          printf '%s\t%s\t%s\t%s\0' $(( ${jobs[$path/file]:-1} * 1000000000000 / fetch_bytes_per_second )) \
            "$(stat -c %Y -- "$unit/file")" "$size" "$unit" >>"$scratch/units"
        done <"$scratch/checksums"
      fi
      sort -z -t $'\t' -k1,1n -k2,2n -k4 "$scratch/units" >"$scratch/evictions"
    }
    measure
    before=$bytes
    if (( bytes > max )); then
      order_units
      exec 3<"$scratch/evictions"
      while (( bytes > max )); do
        removed=0
        count=0
        while (( removed < bytes - max )) && IFS=$'\t' read -r -d '' _ _ size unit <&3; do
          removed=$((removed + size))
          rm -r -- "$unit"
          count=$((count + 1))
        done
        (( count > 0 )) || break
        if [[ -d $dest/disk ]]; then
          find "$dest/disk" -depth -mindepth 1 -type d -empty -delete
        fi
        measure
      done
      exec 3<&-
    fi
    printf 'ci-cache: compressed bytes before=%s after=%s limit=%s\n' "$before" "$bytes" "$max" >&2
    (( bytes <= max )) || fail 'cache cannot fit limit'
    if [[ -n $archive ]]; then mv -- "$scratch/cache.zst" "$archive"; fi
    ;;
  *) fail 'usage: ci-cache.sh {export|manifest|counts|select|subtract|merge|overlay|limit} ...' ;;
esac

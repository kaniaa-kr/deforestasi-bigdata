#!/usr/bin/env fish

mkdir -p data/hansen/lossyear data/hansen/treecover2000

# 1. Deteksi otomatis rilis Hansen GFC terbaru
set VERSION ""
for candidate in GFC-2025-v1.13 GFC-2024-v1.12 GFC-2023-v1.11
    set TEST_URL "https://storage.googleapis.com/earthenginepartners-hansen/$candidate/Hansen_"$candidate"_lossyear_00N_110E.tif"
    if curl -fsI "$TEST_URL" >/dev/null 2>&1
        set VERSION $candidate
        break
    end
end

if test -z "$VERSION"
    echo "Gagal mendeteksi versi rilis Hansen. Periksa koneksi internet."
    exit 1
end

echo "Menggunakan rilis dataset: $VERSION"

# 2. Tile daratan Indonesia (tanpa 10S_100E yang murni samudra)
set TILES \
    10N_090E 00N_090E \
    10N_100E 00N_100E \
    10N_110E 00N_110E 10S_110E \
    10N_120E 00N_120E 10S_120E \
    00N_130E 10S_130E \
    00N_140E 10S_140E

set BASE_URL "https://storage.googleapis.com/earthenginepartners-hansen/$VERSION"

# 3. Unduh semua tile dengan pengecekan ukuran remote (menghindari error 416 & 404)
for layer in lossyear treecover2000
    for tile in $TILES
        set FILE "Hansen_"$VERSION"_"$layer"_"$tile".tif"
        set DEST "data/hansen/$layer/$FILE"
        set URL "$BASE_URL/$FILE"

        # Cek ukuran file di server sekaligus memastikan URL tersedia (bukan 404)
        set REMOTE_SIZE (curl -fsI "$URL" | awk -F': ' '/[Cc]ontent-[Ll]ength/ {print $2}' | tr -d '\r')
        if test -z "$REMOTE_SIZE"
            echo "Skip $layer -> $tile (tidak tersedia / area laut di server)"
            continue
        end

        if test -f "$DEST"
            set LOCAL_SIZE (stat -c%s "$DEST")
            if test "$LOCAL_SIZE" -eq "$REMOTE_SIZE"
                echo "Sudah lengkap: $layer -> $tile ($LOCAL_SIZE bytes)"
                continue
            else if test "$LOCAL_SIZE" -gt "$REMOTE_SIZE"
                echo "File lokal berlebih, mengunduh ulang: $layer -> $tile"
                rm -f "$DEST"
            end
        end

        echo "Mengunduh $layer -> $tile..."
        curl -fL -C - --retry 3 --retry-delay 5 -o "$DEST" "$URL"
        or exit 1
    end
end

echo "Selesai! Total file terunduh:"
find data/hansen -name "*.tif" | wc -l

# 4. Validasi integritas header GeoTIFF
echo "Memeriksa integritas header GeoTIFF..."
set INVALID_FILES (file data/hansen/**/*.tif | grep -v "TIFF image data")
if test -n "$INVALID_FILES"
    echo "PERINGATAN: Ditemukan file bukan TIFF:"
    printf "%s\n" $INVALID_FILES
    exit 1
end
echo "Semua file .tif valid!"

#!/bin/bash
# =====================================================================
# pipeline.sh  -  Peran Data Engineer
# Tahap 1: Data Ingestion & Network Check
# Tahap 2: Data Cleaning & Transformation (Linux pipeline)
#
# Sumber data : Open-Meteo (cuaca + kualitas udara) dan log Apache lokal
# Keluaran    : data/YYYY-MM-DD/
#                 raw/                  JSON mentah dari API (run terakhir)
#                 data_bersih.csv       CSV bersih (bertambah tiap run)
#                 ringkasan.txt         ringkasan statistik hari ini
#                 apache_access.log     log Apache khusus hari ini
#                 apache_ringkasan.txt  ringkasan log Apache
# Log eksekusi: logs/pipeline.log
#
# Cara pakai  : ./pipeline.sh
# Variabel opsional: KEC_FILE (file kecamatan), APACHE_LOG (path log Apache)
# =====================================================================

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
KEC_FILE="${KEC_FILE:-$BASE_DIR/data/kecamatan.txt}"
APACHE_LOG="${APACHE_LOG:-/var/log/apache2/access.log}"

TGL=$(date +%F)
DATA_DIR="$BASE_DIR/data/$TGL"
RAW_DIR="$DATA_DIR/raw"
CSV="$DATA_DIR/data_bersih.csv"
RINGKASAN="$DATA_DIR/ringkasan.txt"
LOG_FILE="$BASE_DIR/logs/pipeline.log"

TMP=$(mktemp)
trap 'rm -f "$TMP"' EXIT

mkdir -p "$RAW_DIR" "$BASE_DIR/logs"

# ---------------------------------------------------------------------
# Fungsi bantu
# ---------------------------------------------------------------------
log() {   # log <LEVEL> <pesan>  -> tampil di layar dan masuk file log
    echo "$(date '+%F %T') [$1] $2" | tee -a "$LOG_FILE"
}

ambil() { # ambil <json> <nama_variabel> -> nilai variabel di blok "current"
    local v
    v=$(echo "$1" | tr -d '\n' | sed 's/.*"current":{//' \
        | grep -o "\"$2\":[^,}]*" | head -1 | cut -d: -f2)
    [[ "$v" == "null" ]] && v=""   # data kosong dari API dibiarkan kosong
    echo "$v"
}

# ---------------------------------------------------------------------
# TAHAP 1a: cek konektivitas jaringan
# ---------------------------------------------------------------------
cek_koneksi() {
    log INFO "Cek koneksi internet..."
    if ! ping -c 1 -W 3 8.8.8.8 >/dev/null 2>&1; then
        log ERROR "Ping 8.8.8.8 gagal: tidak ada koneksi internet. Pipeline dihentikan."
        exit 1
    fi
    local kode
    kode=$(curl -s -o /dev/null --max-time 10 -w '%{http_code}' https://api.open-meteo.com)
    if [[ "$kode" == "000" ]]; then
        log ERROR "api.open-meteo.com tidak terjangkau (cek DNS/proxy). Pipeline dihentikan."
        exit 1
    fi
    log INFO "Koneksi OK"
}

# ---------------------------------------------------------------------
# TAHAP 1b: tarik data mentah dari API untuk setiap kecamatan
# ---------------------------------------------------------------------
ambil_data_api() {
    if [[ ! -f "$KEC_FILE" ]]; then
        log ERROR "File $KEC_FILE tidak ditemukan."
        exit 1
    fi

    local sukses=0 gagal=0
    local waktu kec lat lon nama j_cuaca j_udara
    waktu=$(date '+%F %H:%M:%S')

    while IFS=, read -r kec lat lon; do
        # bersihkan spasi/CR, lewati baris kosong, komentar, dan format salah
        kec=${kec%$'\r'}; lat=${lat//[[:space:]]/}; lon=${lon//[[:space:]]/}
        lon=${lon%$'\r'}
        [[ -z "$kec" || "$kec" == \#* ]] && continue
        if ! [[ "$lat" =~ ^-?[0-9]+(\.[0-9]+)?$ && "$lon" =~ ^-?[0-9]+(\.[0-9]+)?$ ]]; then
            log WARN "Lewati '$kec': lat/lon tidak valid ($lat, $lon)"
            continue
        fi

        nama=${kec// /_}
        local url_cuaca="https://api.open-meteo.com/v1/forecast?latitude=$lat&longitude=$lon&current=temperature_2m,relative_humidity_2m,precipitation,cloud_cover,weather_code"
        local url_udara="https://air-quality-api.open-meteo.com/v1/air-quality?latitude=$lat&longitude=$lon&current=pm2_5,pm10,us_aqi"

        if ! curl -sf --max-time 15 "$url_cuaca" -o "$RAW_DIR/cuaca_$nama.json" \
           || ! curl -sf --max-time 15 "$url_udara" -o "$RAW_DIR/udara_$nama.json"; then
            log WARN "Gagal mengambil data untuk $kec"
            gagal=$((gagal + 1))
            continue
        fi

        j_cuaca=$(cat "$RAW_DIR/cuaca_$nama.json")
        j_udara=$(cat "$RAW_DIR/udara_$nama.json")

        # waktu,kecamatan,lat,lon,suhu,kelembapan,pm2_5,pm10,us_aqi,hujan,awan,kode
        echo "$waktu,$kec,$lat,$lon,$(ambil "$j_cuaca" temperature_2m),$(ambil "$j_cuaca" relative_humidity_2m),$(ambil "$j_udara" pm2_5),$(ambil "$j_udara" pm10),$(ambil "$j_udara" us_aqi),$(ambil "$j_cuaca" precipitation),$(ambil "$j_cuaca" cloud_cover),$(ambil "$j_cuaca" weather_code)" >> "$TMP"

        sukses=$((sukses + 1))
        sleep 1   # jeda supaya tidak menembak API terlalu cepat
    done < "$KEC_FILE"

    log INFO "Ambil data selesai: $sukses sukses, $gagal gagal"
    if [[ $sukses -eq 0 ]]; then
        log ERROR "Tidak ada data yang berhasil diambil. Pipeline dihentikan."
        exit 1
    fi
}

# ---------------------------------------------------------------------
# TAHAP 2a: bersihkan + klasifikasi jadi CSV (awk)
# ---------------------------------------------------------------------
olah_csv() {
    if [[ ! -f "$CSV" ]]; then
        echo "waktu,kecamatan,latitude,longitude,suhu,kelembapan,pm2_5,pm10,us_aqi,hujan_mm,awan_persen,kode_cuaca,status_cuaca,status_suhu,status_kelembapan,kondisi_udara" > "$CSV"
    fi

    awk -F, '
    {
        suhu=$5; hum=$6; aqi=$9; hujan=$10; awan=$11; kode=$12
        if (hujan == "") hujan = 0
        if (awan == "")  awan = 100
        if (kode == "")  kode = -1

        # status cuaca (urutan sama dengan fungsi Python)
        if (kode >= 95)                                   cuaca="Badai Petir"
        else if ((kode>=61 && kode<=67) || (kode>=80 && kode<=82)) cuaca="Hujan"
        else if (kode >= 51 && kode <= 57)                cuaca="Gerimis"
        else if (kode == 45 || kode == 48)                cuaca="Berkabut"
        else if (hujan > 0)                               cuaca="Hujan"
        else if (kode == 0 || awan < 20)                  cuaca="Cerah"
        else if (kode == 1 || kode == 2 || awan <= 80)    cuaca="Berawan"
        else                                              cuaca="Mendung"

        # status suhu (batas sama dengan fungsi cek_status_suhu di Python)
        if (suhu == "")       st="Tidak ada data"
        else if (suhu < 24)   st="Sejuk"
        else if (suhu <= 30)  st="Normal"
        else if (suhu <= 35)  st="Panas"
        else                  st="Sangat Panas"

        # status kelembapan
        if (hum == "")        sk="Tidak ada data"
        else if (hum < 60)    sk="Kering"
        else if (hum <= 80)   sk="Normal"
        else                  sk="Lembap"

        # kondisi udara (US AQI)
        if (aqi == "")        ku="Tidak ada data"
        else if (aqi <= 50)   ku="Baik"
        else if (aqi <= 100)  ku="Sedang"
        else if (aqi <= 150)  ku="Tidak Sehat (Sensitif)"
        else if (aqi <= 200)  ku="Tidak Sehat"
        else if (aqi <= 300)  ku="Sangat Tidak Sehat"
        else                  ku="Berbahaya"

        print $0 "," cuaca "," st "," sk "," ku
    }' "$TMP" >> "$CSV"

    log INFO "CSV bersih diperbarui: $CSV"
}

# ---------------------------------------------------------------------
# TAHAP 2b: ringkasan statistik sederhana dari seluruh CSV hari ini
# ---------------------------------------------------------------------
buat_ringkasan() {
    awk -F, -v tgl="$TGL" '
    NR > 1 {
        n++
        if ($5 != "") { ns++; s += $5
            if (ns == 1 || $5 + 0 > max) { max = $5 + 0; mk = $2; mw = $1 }
            if (ns == 1 || $5 + 0 < min) { min = $5 + 0; nk = $2; nw = $1 } }
        if ($6 != "") { nh++; h += $6 }
        if ($7 != "") { np++; p += $7 }
        if ($8 != "") { nq++; q += $8 }
        cu[$13]++; ud[$16]++
    }
    END {
        if (n == 0) { print "Belum ada data."; exit }
        printf "RINGKASAN DATA TANGGAL %s\n", tgl
        printf "Jumlah baris data   : %d\n", n
        if (ns > 0) {
            printf "Suhu rata-rata      : %.1f C\n", s / ns
            printf "Suhu tertinggi      : %.1f C (%s, %s)\n", max, mk, mw
            printf "Suhu terendah       : %.1f C (%s, %s)\n", min, nk, nw
        } else print "Suhu                : tidak ada data"
        if (nh > 0) printf "Kelembapan rata2    : %.0f %%\n", h / nh
        if (np > 0) printf "PM2.5 rata-rata     : %.1f\n", p / np
        if (nq > 0) printf "PM10 rata-rata      : %.1f\n", q / nq
        print  "Sebaran status cuaca:"
        for (k in cu) printf "  %-25s %d\n", k, cu[k]
        print  "Sebaran kondisi udara:"
        for (k in ud) printf "  %-25s %d\n", k, ud[k]
    }' "$CSV" > "$RINGKASAN"

    log INFO "Ringkasan dibuat: $RINGKASAN"
}

# ---------------------------------------------------------------------
# TAHAP 1c: ambil dan ringkas log Apache lokal (hari ini saja)
# ---------------------------------------------------------------------
ambil_log_apache() {
    local out="$DATA_DIR/apache_ringkasan.txt"
    local salin="$DATA_DIR/apache_access.log"
    local hari
    hari=$(LC_ALL=C date '+%d/%b/%Y')

    if [[ ! -r "$APACHE_LOG" ]]; then
        log WARN "Log Apache tidak bisa dibaca: $APACHE_LOG (cek izin, mis. tambah user ke grup adm)"
        return
    fi

    grep "\[$hari" "$APACHE_LOG" > "$salin"

    {
        echo "RINGKASAN LOG APACHE TANGGAL $TGL"
        echo "Total request: $(wc -l < "$salin")"
        echo
        echo "5 IP teratas:"
        awk '{print $1}' "$salin" | sort | uniq -c | sort -rn | head -5
        echo
        echo "5 halaman teratas:"
        awk '{print $7}' "$salin" | sort | uniq -c | sort -rn | head -5
        echo
        echo "Kode status HTTP:"
        awk '{print $9}' "$salin" | sort | uniq -c | sort -rn
    } > "$out"

    log INFO "Ringkasan log Apache dibuat: $out"
}

# ---------------------------------------------------------------------
# Alur utama
# ---------------------------------------------------------------------
log INFO "===== Pipeline mulai ====="
cek_koneksi
ambil_data_api
olah_csv
buat_ringkasan
ambil_log_apache
log INFO "===== Pipeline selesai ====="

#!/usr/bin/env python3
import sys
import csv

reader = csv.reader(sys.stdin)
header = next(reader, None)  # Lewati baris header

for row in reader:
    try:
        # Ganti indeks 5 dengan nomor indeks kolom 'Complaint Type' atau 'Borough' (dimulai dari 0)
        kategori = row[5].strip()
        if kategori:
            print(f"{kategori}\t1")
    except IndexError:
        continue
import glob
import os
import h5py

# مسار فولدر الداتا الكاملة
DATA_DIR = os.path.join("..", "onboardeu_dataset")
h5_files = sorted(glob.glob(os.path.join(DATA_DIR, "*.h5")))

print(f"Found {len(h5_files)} .h5 files. Starting full verification...\n")

total_vehicles = 0
total_journeys = 0
total_rows = 0
unique_schemas = set()
corrupted_files = []

# المرور على كل ملف من الـ 25 ملف لفحص الهيكل والأعمدة
for file_path in h5_files:
    file_name = os.path.basename(file_path)
    try:
        with h5py.File(file_path, "r") as f:
            vehicles = list(f.keys())
            total_vehicles += len(vehicles)

            for v_id in vehicles:
                group = f[v_id]
                journeys = list(group.keys())
                total_journeys += len(journeys)

                for j_id in journeys:
                    ds = group[j_id]
                    total_rows += ds.shape[0]
                    # تسجيل أسماء الأعمدة للتأكد إنها متطابقة في كل الرحلات
                    if ds.dtype.names:
                        unique_schemas.add(ds.dtype.names)

    except Exception as e:
        corrupted_files.append((file_name, str(e)))

print("=" * 60)
print("FULL DATASET VERIFICATION SUMMARY")
print("=" * 60)
print(f"Total Valid Files   : {len(h5_files) - len(corrupted_files)} / {len(h5_files)}")
print(f"Total Vehicles      : {total_vehicles}")
print(f"Total Journeys      : {total_journeys:,}")
print(f"Total Sensor Rows   : {total_rows:,}")
print(f"Unique Schemas Count: {len(unique_schemas)}")

if len(unique_schemas) == 1:
    print("\nSchema is 100% consistent across all files and journeys:")
    print(list(unique_schemas)[0])
else:
    print("\nWarning! Multiple schemas detected:")
    for s in unique_schemas:
        print(" ->", s)

if corrupted_files:
    print("\nCorrupted files:")
    for name, err in corrupted_files:
        print(f" - {name}: {err}")
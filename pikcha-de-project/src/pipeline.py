from src.etl.extract import extract_raw
from src.etl.transform import transform_stg, build_dds, build_cdm
from src.etl.load import load_stg, load_dds, load_cdm

def run_pipeline() -> None:
    print("[1/5] Extract RAW...")
    raw = extract_raw()

    print("[2/5] Transform STG...")
    stg = transform_stg(raw)
    load_stg(stg)

    print("[3/5] Build & Load DDS...")
    dds = build_dds(stg)
    load_dds(dds)

    print("[4/5] Build & Load CDM (витрины)...")
    cdm = build_cdm(stg, dds)
    load_cdm(cdm)

    print("[5/5] Пайплайн успешно завершён.")

if __name__ == "__main__":
    run_pipeline()
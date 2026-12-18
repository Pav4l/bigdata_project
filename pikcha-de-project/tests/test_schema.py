from src.schema import FIELDS, NUM_FIELDS

def test_schema_has_30_fields():
    assert NUM_FIELDS == 30, "По условию датасет должен содержать 30 полей"

def test_unique_fields():
    assert len(set(FIELDS)) == 30, "Поля должны быть уникальны"
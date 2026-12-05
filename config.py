from pathlib import Path

root_path = Path(__file__).resolve().parent  # repo root, whatever the working directory

data_path = root_path / "data"
raw_data_path = data_path / "raw"
test_data_path = data_path / "test"

bronze_path = data_path / "bronze"
silver_path = data_path / "silver"
staging_path = data_path / "staging"

# Names
names_spaceship = "spaceship_titanic"
names_test_malformed = "test_malformed"

# Inputs
spaceship_csv_path = raw_data_path / "spaceship_titanic_test.csv"
test_malformed_csv_path = test_data_path / "malformed_data.csv"
test_reordered_csv_path = test_data_path / "reordered_data.csv"

# Outputs
spaceship_bronze = bronze_path / names_spaceship
spaceship_bronze_out = spaceship_bronze / "out"
spaceship_bronze_quarantine = spaceship_bronze / "quarantine"

test_malformed_bronze = bronze_path / names_test_malformed
test_malformed_bronze_out = test_malformed_bronze / "out"
test_malformed_bronze_quarantine = test_malformed_bronze / "quarantine"


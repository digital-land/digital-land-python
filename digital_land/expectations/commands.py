from .checkpoints.dataset import DatasetCheckpoint
from .checkpoints.csv import CsvCheckpoint

from digital_land.configuration.main import Config
from digital_land.organisation import Organisation


# in principle the command needs a few things:
# an output directory to store expectation logs in this maybe should be in the general log dir
# the dataset being tested, could get fromm the name of the file but should be supplied incase name changes
# right now typology may not but coulld be used later
# act on critical error is optional
def run_dataset_checkpoint(
    dataset,
    file_path,
    output_dir,
    config: Config,
    organisations: Organisation,
    act_on_critical_error=False,
):
    """
    function to run expectation rules for a given dataset from rules stored in the configuration
    requires the comfiguration to be passed in.
    """
    rules = config.get_expectation_rules(dataset)
    checkpoint = DatasetCheckpoint(dataset, file_path, organisations)
    checkpoint.load(rules)
    prefetch_resources = any(
        rule["operation"] in ("count_deleted_entities", "check_stale_data")
        for rule in rules
    )
    checkpoint.run(prefetch_resources=prefetch_resources)
    checkpoint.save(output_dir)
    # TODO add failure on critical error back in
    if act_on_critical_error:
        checkpoint.act_on_critical_error()


def run_csv_checkpoint(
    dataset,
    file_path,
    output_dir,
    rules,
):
    """
    Run expectation rules against a CSV file using duckdb.
    """
    checkpoint = CsvCheckpoint(dataset, file_path)
    checkpoint.load(rules)
    checkpoint.run()
    checkpoint.save(output_dir)

"""Run the same integration checks locally, in Docker and in the SIF."""

from .test_liftover import test_liftover, test_map_to_genome, test_negative_pair
from .test_merge import test_merge
from .test_mapping import test_mapping
from .test_reports import test_assay_target, test_dependencies, test_reports, test_spike_counts

if __name__ == "__main__":
    test_mapping()
    test_merge()
    test_liftover()
    test_negative_pair()
    test_map_to_genome()
    test_spike_counts()
    test_reports()
    test_assay_target()
    test_dependencies()

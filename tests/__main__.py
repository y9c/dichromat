"""Run the same integration checks locally, in Docker and in the SIF."""

from pathlib import Path
from tempfile import TemporaryDirectory

from .test_streaming import test_grouped_counts, test_qc_boundaries, test_adapter_status_and_range
from .test_site_models import test_controls, test_end_to_end
from .test_background import test_partition_names, test_background, test_sparse_site_probabilities, test_multilibrary_gate
from .test_retained import test_retained
from .test_resolve import test_exact_pair
from .test_countmut import test_overlap, test_selected_mate
from .test_overview import test_overview
from .test_cam_trim import test_cam_insert, test_unstranded_readthrough_is_not_a_five_prime_primer
from .test_ends import test_reverse_library_cycles
from .test_liftover import test_liftover, test_map_to_genome, test_negative_pair
from .test_merge import test_merge, test_merge_batches, test_pileup_inputs, test_reference_pileups
from .test_layer_stats import test_layer_stats, test_rnaseq_worker_budget
from .test_mapping import test_mapping
from .test_reports import test_motif_layers, test_assay_target, test_dependencies, test_reports, test_spike_counts

if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        test_grouped_counts(Path(tmp))
        test_qc_boundaries(Path(tmp))
        test_adapter_status_and_range(Path(tmp))
    test_controls()
    with TemporaryDirectory() as tmp:
        test_end_to_end(Path(tmp))
    test_background()
    test_partition_names()
    test_sparse_site_probabilities()
    test_multilibrary_gate()
    with TemporaryDirectory() as tmp:
        test_exact_pair(Path(tmp))
        test_overlap(Path(tmp))
        test_selected_mate(Path(tmp))
        test_cam_insert(Path(tmp))
        test_unstranded_readthrough_is_not_a_five_prime_primer(Path(tmp))
        test_overview(Path(tmp))
        test_reverse_library_cycles(Path(tmp))
    with TemporaryDirectory() as tmp:
        test_rnaseq_worker_budget(Path(tmp))
    test_layer_stats()
    test_mapping()
    test_merge()
    test_merge_batches()
    test_pileup_inputs()
    test_reference_pileups()
    test_liftover()
    test_negative_pair()
    test_retained()
    test_map_to_genome()
    test_spike_counts()
    test_reports()
    test_motif_layers()
    test_assay_target()
    test_dependencies()

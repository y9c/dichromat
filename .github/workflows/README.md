# Build and publication

- `ci.yml` checks Python and shell syntax, archives the source and runs Trivy. Pull requests and non-main branches also build the Docker image without publishing it.
- `release-packager.yml` builds the main branch once. The Dockerfile runs the synthetic integration tests before upload. The workflow converts that image digest to SIF, checks the installed tools and exercises the QC report before attaching the SIF to the nightly release.
- `release.yml` handles version tags. A main branch push does not create a stable version tag.

The registry and release jobs use the workflow token. Keep credentials and local sequencing data out of the Docker build context.

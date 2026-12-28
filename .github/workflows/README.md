# Build and publication

- `ci.yml` checks Python and shell syntax, archives the source and runs Trivy. Pull requests and non-main branches also build the Docker image without publishing it.
- `release-packager.yml` builds the main branch once. The Dockerfile runs the synthetic integration tests before upload. The workflow converts that image digest to SIF, checks the installed tools and exercises the QC report before attaching the SIF to the nightly release.
- `release.yml` runs automatically for vX.Y.0 tags. Dispatch it manually on a matching patch tag for a hotfix. Only a matching version tag publishes the stable SIF and latest image. Main updates the nightly image. Releases use GitHub and GHCR only.
- `benchmark.yml` reruns the published SIF on data-v1 after a successful Release, a data release or manual dispatch. Its six parallel runs supply the Pages reports and the README figure.

Both image workflows verify the installed Python packages against [one pin file](../../docker/requirements.txt). The registry and release jobs use the workflow token. Keep credentials and local sequencing data out of the Docker build context.

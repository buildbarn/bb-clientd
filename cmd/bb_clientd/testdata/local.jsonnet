// Use the shipped cache configuration with test-sized block devices.
(import '../../../configs/bb_clientd.jsonnet') {
  casBlocksSizeBytes:: 16 * 1024 * 1024,
  cmsBlocksSizeBytes:: 8 * 1024 * 1024,
  cmsKeyLocationMapSizeBytes:: 1024 * 1024,
  acBlocksSizeBytes:: 8 * 1024 * 1024,
}

# Moved Terraform tests

`module.tftest.hcl` is the `terraform test` file of the Fargate module that
used to live in `deploy/terraform/aws-fargate`. The module itself moved to
<https://github.com/elastio/elastio-stack/tree/master/database-monitoring/terraform>.

The file is kept here, unchanged, so it is not lost while the module settles
in elastio-stack. It does not run from this directory: it expects the module's
`.tf` files beside it. Copy it to the module's `tests/` directory in
elastio-stack, then delete this directory.

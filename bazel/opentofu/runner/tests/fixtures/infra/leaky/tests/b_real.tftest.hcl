run "sees_real_value" {
  command = apply

  assert {
    condition     = terraform_data.subject.output == "real"
    error_message = "a file-level override from another test file leaked"
  }
}

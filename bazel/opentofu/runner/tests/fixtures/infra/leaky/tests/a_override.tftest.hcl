override_resource {
  target = terraform_data.subject
  values = { output = "overridden" }
}

run "sees_override" {
  command = apply

  assert {
    condition     = terraform_data.subject.output == "overridden"
    error_message = "the file-level override was not applied"
  }
}

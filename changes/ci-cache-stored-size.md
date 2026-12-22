### Fixed

- A cache promotion no longer refuses a snapshot for the bytes GitHub's archive adds to what the limit step measured
  (run 51013394035 stored 0.019% over its budget and the generation was discarded). The replacement now checks only what
  GitHub stored against the repository and Bazel-and-Nix totals, and a refusal names the condition that failed and its
  numbers instead of calling the generation "unverified".

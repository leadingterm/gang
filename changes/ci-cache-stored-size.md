### Fixed

- A cache promotion no longer refuses a snapshot for the bytes GitHub's archive adds to it. The size check admits a
  saved snapshot up to 1% over its budget (the archive that run 51013394035 stored was 0.019% over the plain-tar
  measure and was discarded), and a refusal now names the condition that failed and its numbers instead of calling the
  generation "unverified".

### Fixed

- Reclaim measured spare CPU from background actions even when they request an explicit CPU floor. Gate and interactive actions can claim that spare CPU and still protect their own explicit reservations once dispatched.

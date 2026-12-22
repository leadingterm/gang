### Fixed

- A higher tier passes a held worker only while it has dispatch credit on the fleet. Before, a stream of Gate work refilled a worker an Interactive head had held for a wait as fast as it drained, so the hold never ended: on the ARM fleet medium Interactive and Gate actions waited 50 to 60 minutes behind small Gate actions that used more CPU than they reserved. A head that has held a worker for a wait now starts within the drain of that worker, behind only the older heads of its tier.

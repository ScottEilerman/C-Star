When its source repository cannot be reached, a step now stages a tag or commit from the cached clone, with a warning, instead of failing and deleting that clone.
- The MARBL source of a GPU model is now cached and staged in the same way.
- A branch still needs the network.
- A cached clone is now removed only once a new one has taken its place, and a damaged one is no longer used.

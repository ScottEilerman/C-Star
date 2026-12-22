When its source repository cannot be reached, a step now stages a tag or commit from the cached clone, with a warning, instead of failing and deleting that clone.
- A branch still needs the network, and so do the submodules of a GPU model.
- A cached clone is now removed only once a new one has taken its place, and a damaged one is no longer used.

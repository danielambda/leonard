# leonard-macros (planned)

Reserved for the composition macros described in the design note (stage 5):

- build a parent command enum from per-module child enums,
- forward `encode`, `decode`, and `apply` through the tree,
- keep stable command names independent of Rust module paths,
- generate typed response registration where possible.

The first prototype wires commands by hand through `leonard::App`; that keeps
the data model explicit while the core is being validated.

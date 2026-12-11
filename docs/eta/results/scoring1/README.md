# First test scoring (superseded)

These files are the first and superseded scoring of the test split, kept unchanged, with the selection they were scored with (`selection.md`, `selection.json`, copied from commit `693fd30` (was `7ce499a` before rebase)).

That selection took the hybrid cutoff as the smallest cutoff within 1 % of the best validation MAE. The tie rule's "simpler" was only defined for the model settings, not for a cutoff, so that was an interpretation rather than the rule. The cutoff is now the best on validation (`config/eta_eval.yaml`), and the test split was scored a second time with it: `../test.md`.

# Run lab tests from repo root:
#   make mr
#   make RUN="-run TestWc" mr
#   make kvsrv1
#   make RUN="-run TestReliablePut" kvsrv1

.PHONY: mr kvsrv1 lock1
mr:
	$(MAKE) -C src mr $(if $(RUN),RUN="$(RUN)")

kvsrv1:
	$(MAKE) -C src kvsrv1 $(if $(RUN),RUN="$(RUN)")

lock1:
	$(MAKE) -C src lock1 $(if $(RUN),RUN="$(RUN)")
# Student

- Name: Shivu Donmardi Gorva

# How to run

- `docker build .`
- `docker compose -f <docker compose file> up`

- All test cases are working.

- To test the Testcase 4: Leader Crash for the NOTHING scenario, `crashLeaderWithNothing` can be set to `1` in the config parameters.
- I did not have to use any other script, to crash a peer when the -c flag hasn't been provided we can just use `docket stop <container id>` and the DEL flow should work just as expected.

# Configuration Parameters

- All configuration parameters can be found in `config/config.c`

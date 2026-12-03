# CST306 Group Project: Bubble Tea Shop

A bubble tea shop has a pickup counter that holds only 3 cups. 2 baristas make drinks and put them on the counter; 3 delivery riders take them off and deliver them. The counter is shared, so it is protected with 2 semaphores and 1 mutex (the producer-consumer problem).

| Real life | In the code | Value |
|---|---|---|
| Baristas (producers) | `barista()` threads | 2, each makes 6 drinks |
| Delivery riders (consumers) | `rider()` threads | 3, each delivers 4 drinks |
| Pickup counter (shared resource) | `counter[COUNTER_SIZE]` | 3 spaces |
| Free spaces on the counter | semaphore `empty` | starts at 3 |
| Drinks waiting for pickup | semaphore `full` | starts at 0 |
| Only one hand on the counter at a time | `counter_mutex` | unlocked |

## Build and run (Linux)

```bash
gcc bubbletea.c -o bubbletea -pthread -Wall
./bubbletea
```

The program prints the team's student IDs, one line per event, and an end-of-shift summary that checks rules R1 to R4 and prints PASS or FAIL. The exit code is 0 on PASS and 1 on FAIL, so it can be tested in a loop:

```bash
for i in $(seq 10); do ./bubbletea > /dev/null && echo PASS || echo FAIL; done
```

## Failure demos (Section C)

Each demo removes one synchronization step with a compile flag; the normal code stays unchanged.

```bash
gcc bubbletea.c -o demo1 -pthread -Wall -DNO_EMPTY   # no sem_wait(&empty): breaks R1
gcc bubbletea.c -o demo2 -pthread -Wall -DNO_FULL    # no sem_wait(&full):  breaks R2
gcc bubbletea.c -o demo3 -pthread -Wall -DNO_MUTEX   # no counter_mutex:    breaks R3
```

Demo 3 fails every run because both baristas use the same preparation times, so they reach the counter at the same moment, and each person keeps a hand on the counter for `HANDLING_US` (0.05 s). Without the mutex the two overlap in that window, and the program counts how many people are at the counter at once.

## Repository layout

- `bubbletea.c` is the final program.
- `drafts/member-N.c` holds each member's full version, merged from the `member-N` branches.

## How the final code was built

All 5 members implemented a full version. The final code is based on Member 3's version, with improvements from Members 1, 2, 4 and 5:

| From | What the final code takes |
|---|---|
| Member 3 | Overall structure and header comment; `place_drink_on_counter()` / `take_drink_from_counter()`; one `printf` per output line; per-rule summary with PASS/FAIL and exit code |
| Member 5 | Fixed timings so every run shows riders waiting, a full counter and a waiting barista; order numbers per barista; "delivers Drink N" lines; check that every drink is delivered exactly once |
| Member 1 | `lock_counter()` / `unlock_counter()` and `wait_for_free_space()` / `wait_for_drink()` helpers; handling time inside the critical section, which makes demo 3 reliable |
| Member 4 | Mode banner for every build; error checks on semaphore, mutex and thread setup; step comments that match the flowcharts |
| Member 2 | Check that the counter is empty at the end of the shift |

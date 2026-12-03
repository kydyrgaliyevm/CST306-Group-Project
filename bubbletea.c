/*
 * bubbletea.c  -  CST306 Group Project: Semaphore Application (with Mutex)
 *
 * SCENARIO
 *   A bubble tea shop has a pickup counter that holds only 3 cups.
 *   2 baristas make drinks and put them on the counter.
 *   3 delivery riders (GrabFood / foodpanda style) take drinks off the counter
 *   and deliver them. Every person is one thread (5 threads in total).
 *   This is the classic producer-consumer (bounded buffer) problem.
 *
 * REAL LIFE  ->  CODE
 *   Baristas (producers)             barista() threads      2, make 6 drinks each
 *   Delivery riders (consumers)      rider() threads        3, deliver 4 drinks each
 *   Pickup counter (shared resource) counter[COUNTER_SIZE]  3 spaces
 *   Free spaces on the counter       semaphore  empty       starts at 3
 *   Drinks waiting for pickup        semaphore  full        starts at 0
 *   Only one hand on the counter     mutex      counter_mutex
 *
 * RULES THE PROGRAM MUST KEEP
 *   R1  Never more than 3 drinks on the counter (a barista waits if it is full).
 *   R2  A rider never takes from an empty counter (a rider waits for a drink).
 *   R3  Only one person touches the counter at a time (no two drinks in the
 *       same space, no drink taken twice).
 *   R4  Every drink made is delivered exactly once; the program ends by itself.
 *
 * BUILD AND RUN (Linux)
 *   gcc bubbletea.c -o bubbletea -pthread -Wall
 *   ./bubbletea
 *
 * FAILURE DEMOS (each removes ONE synchronization step, normal code stays clean)
 *   gcc bubbletea.c -o demo1 -pthread -Wall -DNO_EMPTY    removes sem_wait(&empty), breaks R1
 *   gcc bubbletea.c -o demo2 -pthread -Wall -DNO_FULL     removes sem_wait(&full),  breaks R2
 *   gcc bubbletea.c -o demo3 -pthread -Wall -DNO_MUTEX    removes counter_mutex,    breaks R3
 *
 * KEY RULE
 *   Always sem_wait() BEFORE locking the mutex and sem_post() AFTER unlocking.
 *   A thread that waits while holding the mutex blocks everyone else out of the
 *   counter, so nobody can ever free a space or add a drink: deadlock.
 */

#define _POSIX_C_SOURCE 200809L   /* clock_gettime, nanosleep */

#include <pthread.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

/* ------------------------------------------------------------------------ */
/* Shop settings                                                            */
/* ------------------------------------------------------------------------ */

#define NUM_BARISTAS        2   /* baristas (producer threads) working today        */
#define NUM_RIDERS          3   /* delivery riders (consumer threads) waiting       */
#define COUNTER_SIZE        3   /* cups the pickup counter can hold at once         */
#define DRINKS_PER_BARISTA  6   /* drinks each barista makes during the shift       */
#define DRINKS_PER_RIDER    4   /* drinks each rider delivers during the shift      */

/* Total drinks the shop makes in one run (and must deliver, rule R4). */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)

/* Every drink made must have a rider to deliver it, otherwise R4 could never hold. */
_Static_assert(NUM_BARISTAS * DRINKS_PER_BARISTA == NUM_RIDERS * DRINKS_PER_RIDER,
               "drinks made must equal drinks delivered");

/* Value stored in a counter space that holds no cup (drinks are numbered from 1). */
#define EMPTY_SLOT          0

/* Time is simulated: 1 tick = 1 shop minute = TICK_MS real milliseconds. */
#define TICK_MS             250

/* Time a person's hand is on the counter while putting down or picking up a cup.
 * It is spent while holding counter_mutex, so with the mutex nobody else can touch
 * the counter meanwhile. In the NO_MUTEX demo this is the moment two people overlap. */
#define HANDLING_MS         50

/* Fixed timings, so every run tells the same story: the riders wait at opening
 * (counter empty), then the baristas work faster than the riders deliver, so the
 * counter fills up to 3 and a barista has to wait with a finished drink.
 * Both baristas follow the same recipe times, so they often reach the counter
 * together, which is exactly when the mutex matters. */
static const int make_ticks[DRINKS_PER_BARISTA] = {2, 1, 1, 1, 2, 2};   /* per drink */
static const int deliver_ticks[NUM_RIDERS]      = {3, 4, 5};            /* per rider */

/* Team member IDs printed at the top of the output (brief item b). */
#define NUM_TEAM_MEMBERS    5
static const char *team_ids[NUM_TEAM_MEMBERS] = {
    "AIT2504567", "AIT2502151", "AIT2504354", "AIT2504353", "AIT2504355"
};

/* ------------------------------------------------------------------------ */
/* Shared data  (every variable in this block is protected by counter_mutex)*/
/* ------------------------------------------------------------------------ */

static int counter[COUNTER_SIZE];   /* the pickup counter: drink number in each space, or EMPTY_SLOT */
static int in_index  = 0;           /* next space a barista puts a drink into                       */
static int out_index = 0;           /* next space a rider takes a drink from                        */
static int on_counter = 0;          /* cups sitting on the counter right now                        */

/* Statistics used by the end-of-run PASS/FAIL summary. */
static int drinks_made      = 0;    /* drinks baristas have put on the counter                      */
static int drinks_delivered = 0;    /* real drinks riders have taken off the counter                */
static int max_on_counter   = 0;    /* most cups on the counter at one time (R1)                    */
static int overflow_count   = 0;    /* R1 broken: drink put down on a full counter                  */
static int empty_take_count = 0;    /* R2 broken: rider reached for a drink on an empty counter     */
static int times_delivered[TOTAL_DRINKS + 1];   /* how often each drink 1..12 was picked up (R4)    */

/* ------------------------------------------------------------------------ */
/* Synchronization objects                                                  */
/* ------------------------------------------------------------------------ */

static sem_t empty;                 /* counts FREE spaces on the counter; starts at COUNTER_SIZE */
static sem_t full;                  /* counts drinks WAITING for pickup;  starts at 0            */
static pthread_mutex_t counter_mutex;   /* "one hand on the counter at a time"                   */

/* Self-check for R3: how many people have a hand on the counter right now.
 * Atomic, so it counts correctly even in the NO_MUTEX demo where nothing else is safe.
 * With the mutex it can never go above 1. */
static atomic_int people_at_counter = 0;
static atomic_int clash_count       = 0;    /* R3 broken: a second person reached the busy counter */

static struct timespec start_time;  /* when the shop opened (for the [t= ] column) */

/* ------------------------------------------------------------------------ */
/* Small helpers                                                            */
/* ------------------------------------------------------------------------ */

/* Sleep for the given number of milliseconds. */
static void sleep_ms(long ms)
{
    struct timespec pause;
    pause.tv_sec  = ms / 1000;
    pause.tv_nsec = (ms % 1000) * 1000000L;
    nanosleep(&pause, NULL);
}

/* Whole ticks (shop minutes) since the shop opened. */
static int elapsed_ticks(void)
{
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    long ms = (now.tv_sec - start_time.tv_sec) * 1000L
            + (now.tv_nsec - start_time.tv_nsec) / 1000000L;
    return (int)(ms / TICK_MS);
}

/* Draw the counter as text, e.g. "[ D2 ][ D4 ][ -- ]". Caller holds counter_mutex. */
static void format_counter(char *text, size_t size)
{
    size_t used = 0;
    text[0] = '\0';
    for (int i = 0; i < COUNTER_SIZE && used < size; i++) {
        int written;
        if (counter[i] == EMPTY_SLOT)
            written = snprintf(text + used, size - used, "[ -- ]");
        else
            written = snprintf(text + used, size - used, "[ D%-2d]", counter[i]);
        if (written < 0)
            break;
        used += (size_t)written;
    }
}

/* Print one event line:  [t= 3] Barista 1 | puts Drink 3 on counter  [ D1 ][ D3 ][ -- ]
 * The whole line goes out in ONE printf so lines from different threads never mix.
 * Pass show_counter = 1 only while holding counter_mutex, so the picture is consistent. */
static void log_event(const char *role, int id, const char *action, int show_counter)
{
    char picture[64];
    if (show_counter) {
        format_counter(picture, sizeof picture);
        printf("[t=%2d] %-7s %d | %-36s %s\n", elapsed_ticks(), role, id, action, picture);
    } else {
        printf("[t=%2d] %-7s %d | %s\n", elapsed_ticks(), role, id, action);
    }
}

/* Take the counter: only one hand on the counter at a time (rule R3).
 * The NO_MUTEX demo switches the lock off; the head count then shows the clash. */
static void lock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_lock(&counter_mutex);
#endif
    if (atomic_fetch_add(&people_at_counter, 1) > 0)   /* someone else is already there */
        atomic_fetch_add(&clash_count, 1);
}

/* Hand the counter over to the next person. */
static void unlock_counter(void)
{
    atomic_fetch_sub(&people_at_counter, 1);
#ifndef NO_MUTEX
    pthread_mutex_unlock(&counter_mutex);
#endif
}

/* A barista with a finished drink waits for a FREE SPACE on the counter (rule R1).
 * sem_trywait fails only when the counter is full, so we can say that we wait.
 * The NO_EMPTY demo removes this wait. */
static void wait_for_free_space(int id, int drink)
{
#ifndef NO_EMPTY
    if (sem_trywait(&empty) != 0) {
        char action[64];
        snprintf(action, sizeof action, "counter FULL, waits with Drink %d", drink);
        log_event("Barista", id, action, 0);
        sem_wait(&empty);           /* sleep until a rider frees a space */
    }
#else
    (void)id;                       /* demo 1: the barista never waits */
    (void)drink;
#endif
}

/* A rider waits until a DRINK IS READY on the counter (rule R2).
 * sem_trywait fails only when no drink is waiting, so we can say that we wait.
 * The NO_FULL demo removes this wait. */
static void wait_for_drink(int id)
{
#ifndef NO_FULL
    if (sem_trywait(&full) != 0) {
        log_event("Rider", id, "counter EMPTY, waits for a drink", 0);
        sem_wait(&full);            /* sleep until a barista puts a drink down */
    }
#else
    (void)id;                       /* demo 2: the rider never waits */
#endif
}

/* ------------------------------------------------------------------------ */
/* Counter operations (called ONLY while the caller holds counter_mutex)    */
/* ------------------------------------------------------------------------ */

/* A barista puts the drink into the next space of the counter.
 * If that space still holds a cup, it says why: another person is at the counter
 * at the same moment (R3), or the counter had no free space at all (R1). */
static void place_drink_on_counter(int barista_id, int drink)
{
    char action[64];
    int slot     = in_index;            /* the space this barista uses                 */
    int occupant = counter[slot];       /* what is in that space now (should be empty) */

    if (occupant == EMPTY_SLOT) {
        /* Normal case: a free space. */
        on_counter++;
        snprintf(action, sizeof action, "puts Drink %d on counter", drink);
    } else if (atomic_load(&people_at_counter) > 1) {
        /* R3 broken: another barista is using this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: Drink %d lands on D%d", drink, occupant);
    } else {
        /* R1 broken: no free space, the barista put the drink down anyway. */
        overflow_count++;
        snprintf(action, sizeof action, "!! NO SPACE: Drink %d knocks off D%d", drink, occupant);
    }

    counter[slot] = drink;                      /* put the cup down                 */
    sleep_ms(HANDLING_MS);                      /* hand on the counter for a moment */
    in_index = (slot + 1) % COUNTER_SIZE;       /* next drink goes in the next space, 2 wraps to 0 */

    drinks_made++;
    if (on_counter > max_on_counter)
        max_on_counter = on_counter;

    log_event("Barista", barista_id, action, 1);
}

/* A rider takes the oldest drink off the counter.
 * Returns the drink number, or EMPTY_SLOT if there was nothing to take.
 * If the space is empty, it says why: another rider got there at the same
 * moment (R3), or there was no drink ready at all (R2). */
static int take_drink_from_counter(int rider_id)
{
    char action[64];
    int slot  = out_index;              /* the space this rider takes from */
    int drink = counter[slot];          /* the cup this rider finds there  */

    if (drink != EMPTY_SLOT) {
        /* Normal case: a real drink. */
        counter[slot] = EMPTY_SLOT;                 /* the space is free again */
        on_counter--;
        drinks_delivered++;
        times_delivered[drink]++;
        snprintf(action, sizeof action, "takes Drink %d", drink);
    } else if (atomic_load(&people_at_counter) > 1) {
        /* R3 broken: another rider is emptying this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: space already emptied");
    } else {
        /* R2 broken: the rider reached for a drink that is not there. */
        empty_take_count++;
        snprintf(action, sizeof action, "!! NOTHING READY: grabs nothing");
    }

    sleep_ms(HANDLING_MS);                      /* hand on the counter for a moment */
    out_index = (slot + 1) % COUNTER_SIZE;      /* next rider takes the next space, 2 wraps to 0 */

    log_event("Rider", rider_id, action, 1);
    return drink;
}

/* ------------------------------------------------------------------------ */
/* Threads                                                                  */
/* ------------------------------------------------------------------------ */

/* Barista thread (producer): makes DRINKS_PER_BARISTA drinks, one at a time.
 * arg points to this barista's number (1..NUM_BARISTAS). */
static void *barista(void *arg)
{
    int id = *(int *)arg;

    for (int k = 0; k < DRINKS_PER_BARISTA; k++) {
        /* Order ticket: barista 1 makes drinks 1, 3, 5 ..., barista 2 makes 2, 4, 6 ... */
        int drink = id + NUM_BARISTAS * k;

        /* Step 1: make the drink at the workstation, away from the counter (no lock held). */
        sleep_ms((long)make_ticks[k] * TICK_MS);

        /* Step 2: wait for a free space on the counter: sem_wait(&empty).  (R1) */
        wait_for_free_space(id, drink);

        /* Step 3: only this barista touches the counter now.               (R3) */
        lock_counter();

        /* Step 4: put the drink into counter[in_index]. */
        place_drink_on_counter(id, drink);

        /* Step 5: hand off the counter. */
        unlock_counter();

        /* Step 6: one more drink is ready: sem_post(&full) wakes a waiting rider. */
        sem_post(&full);
    }

    log_event("Barista", id, "finished the shift", 0);
    return NULL;
}

/* Rider thread (consumer): delivers DRINKS_PER_RIDER drinks, one at a time.
 * arg points to this rider's number (1..NUM_RIDERS). */
static void *rider(void *arg)
{
    int id = *(int *)arg;

    for (int k = 0; k < DRINKS_PER_RIDER; k++) {
        /* Step 1: wait until a drink is ready: sem_wait(&full).            (R2) */
        wait_for_drink(id);

        /* Step 2: only this rider touches the counter now.                 (R3) */
        lock_counter();

        /* Step 3: take the oldest drink from counter[out_index]. */
        int drink = take_drink_from_counter(id);

        /* Step 4: hand off the counter. */
        unlock_counter();

        /* Step 5: one more space is free: sem_post(&empty) wakes a waiting barista. */
        sem_post(&empty);

        /* Step 6: ride off and deliver the drink (no lock held). */
        sleep_ms((long)deliver_ticks[id - 1] * TICK_MS);
        if (drink != EMPTY_SLOT) {
            char action[64];
            snprintf(action, sizeof action, "delivers Drink %d to the customer", drink);
            log_event("Rider", id, action, 0);
        }
    }

    log_event("Rider", id, "finished the shift", 0);
    return NULL;
}

/* ------------------------------------------------------------------------ */
/* End-of-run summary                                                       */
/* ------------------------------------------------------------------------ */

/* Count the cups still sitting on the counter (used after all threads end). */
static int count_cups_left_on_counter(void)
{
    int cups = 0;
    for (int i = 0; i < COUNTER_SIZE; i++)
        if (counter[i] != EMPTY_SLOT)
            cups++;
    return cups;
}

/* Print one check line and return 1 if it passed, 0 if it failed. */
static int report_check(const char *label, int ok, const char *detail)
{
    printf("  %-26s %-12s %s\n", label, detail, ok ? "PASS" : "FAIL");
    return ok;
}

/* Print the summary and return 1 if every rule held, otherwise 0.
 * Called after pthread_join, so no thread is touching the shared data any more. */
static int print_summary(void)
{
    char detail[32];
    int lost = 0, twice = 0;

    /* R4: every drink 1..12 must have been picked up exactly once. */
    for (int d = 1; d <= TOTAL_DRINKS; d++) {
        if (times_delivered[d] == 0)
            lost++;
        if (times_delivered[d] > 1)
            twice++;
    }
    int cups_left = count_cups_left_on_counter();

    printf("\n================ END-OF-SHIFT SUMMARY ================\n");

    snprintf(detail, sizeof detail, "%d / %d", drinks_made, TOTAL_DRINKS);
    int made_ok = report_check("Drinks made", drinks_made == TOTAL_DRINKS, detail);

    snprintf(detail, sizeof detail, "%d / %d", drinks_delivered, TOTAL_DRINKS);
    int delivered_ok = report_check("Drinks delivered", drinks_delivered == TOTAL_DRINKS, detail);

    snprintf(detail, sizeof detail, "%d (max %d)", max_on_counter, COUNTER_SIZE);
    int max_ok = report_check("Most cups on counter", max_on_counter <= COUNTER_SIZE, detail);

    snprintf(detail, sizeof detail, "%d", overflow_count);
    int overflow_ok = report_check("Put on a full counter", overflow_count == 0, detail);

    snprintf(detail, sizeof detail, "%d", empty_take_count);
    int empty_ok = report_check("Taken from empty counter", empty_take_count == 0, detail);

    int clashes = atomic_load(&clash_count);
    snprintf(detail, sizeof detail, "%d", clashes);
    int clash_ok = report_check("Two people at counter", clashes == 0, detail);

    snprintf(detail, sizeof detail, "%d / %d", lost, twice);
    int once_ok = report_check("Lost / taken twice", lost == 0 && twice == 0, detail);

    snprintf(detail, sizeof detail, "%d", cups_left);
    int left_ok = report_check("Cups left on counter", cups_left == 0, detail);

    int r1_ok = max_ok && overflow_ok;                          /* R1: never above 3 cups         */
    int r2_ok = empty_ok;                                       /* R2: never take from empty      */
    int r3_ok = clash_ok && twice == 0;                         /* R3: one hand at a time         */
    int r4_ok = made_ok && delivered_ok && once_ok && left_ok;  /* R4: every drink delivered once */

    printf("\n  R1 at most %d cups on counter    : %s\n", COUNTER_SIZE, r1_ok ? "kept" : "BROKEN");
    printf("  R2 never take from empty        : %s\n", r2_ok ? "kept" : "BROKEN");
    printf("  R3 one hand at a time           : %s\n", r3_ok ? "kept" : "BROKEN");
    printf("  R4 %d made, each delivered once : %s\n", TOTAL_DRINKS, r4_ok ? "kept" : "BROKEN");

    int all_ok = r1_ok && r2_ok && r3_ok && r4_ok;
    printf("\n  RESULT: %s\n", all_ok ? "PASS - all synchronization rules held"
                                      : "FAIL - synchronization error detected");
    printf("======================================================\n");
    return all_ok;
}

/* ------------------------------------------------------------------------ */
/* main                                                                     */
/* ------------------------------------------------------------------------ */

int main(void)
{
    pthread_t barista_threads[NUM_BARISTAS];
    pthread_t rider_threads[NUM_RIDERS];
    int barista_ids[NUM_BARISTAS];      /* each thread gets its own id variable */
    int rider_ids[NUM_RIDERS];

    setvbuf(stdout, NULL, _IOLBF, 0);   /* print every line as soon as it is complete */

    /* Team member IDs first (brief item b). */
    for (int i = 0; i < NUM_TEAM_MEMBERS; i++)
        printf("%s%s", team_ids[i], (i < NUM_TEAM_MEMBERS - 1) ? ", " : "\n");
    printf("CST306 Group Project - Bubble Tea Shop Pickup Counter\n");
    printf("%d baristas, %d riders, %d-cup counter, %d drinks\n",
           NUM_BARISTAS, NUM_RIDERS, COUNTER_SIZE, TOTAL_DRINKS);
#if defined(NO_EMPTY)
    printf("MODE: DEMO 1 - sem_wait(&empty) removed, expect R1 to break\n");
#elif defined(NO_FULL)
    printf("MODE: DEMO 2 - sem_wait(&full) removed, expect R2 to break\n");
#elif defined(NO_MUTEX)
    printf("MODE: DEMO 3 - counter_mutex removed, expect R3 to break\n");
#else
    printf("MODE: NORMAL - full synchronization, expect PASS\n");
#endif
    printf("------------------------------------------------------\n");

    /* Open the shop: every counter space starts empty. */
    for (int i = 0; i < COUNTER_SIZE; i++)
        counter[i] = EMPTY_SLOT;

    /* empty = all 3 spaces free, full = no drinks ready yet, mutex = nobody at the counter. */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0 ||
        sem_init(&full, 0, 0) != 0 ||
        pthread_mutex_init(&counter_mutex, NULL) != 0) {
        perror("could not set up semaphores/mutex (sem_init needs Linux, not macOS)");
        return EXIT_FAILURE;
    }

    clock_gettime(CLOCK_MONOTONIC, &start_time);

    /* Everybody starts work: 2 baristas and 3 riders = 5 threads. */
    for (int i = 0; i < NUM_BARISTAS; i++) {
        barista_ids[i] = i + 1;
        if (pthread_create(&barista_threads[i], NULL, barista, &barista_ids[i]) != 0) {
            fprintf(stderr, "could not start barista %d\n", i + 1);
            return EXIT_FAILURE;
        }
    }
    for (int i = 0; i < NUM_RIDERS; i++) {
        rider_ids[i] = i + 1;
        if (pthread_create(&rider_threads[i], NULL, rider, &rider_ids[i]) != 0) {
            fprintf(stderr, "could not start rider %d\n", i + 1);
            return EXIT_FAILURE;
        }
    }

    /* Close the shop only after every barista and rider has finished. */
    for (int i = 0; i < NUM_BARISTAS; i++)
        pthread_join(barista_threads[i], NULL);
    for (int i = 0; i < NUM_RIDERS; i++)
        pthread_join(rider_threads[i], NULL);

    int passed = print_summary();

    /* Clean up. */
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);

    return passed ? EXIT_SUCCESS : EXIT_FAILURE;   /* exit code lets a test loop detect FAIL */
}

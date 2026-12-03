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

#include <pthread.h>
#include <semaphore.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

/* ------------------------------------------------------------------------ */
/* Shop settings                                                            */
/* ------------------------------------------------------------------------ */

#define NUM_BARISTAS        2   /* baristas (producer threads) working today        */
#define NUM_RIDERS          3   /* delivery riders (consumer threads) waiting       */
#define COUNTER_SIZE        3   /* cups the pickup counter can hold at once         */
#define DRINKS_PER_BARISTA  6   /* drinks each barista makes during the shift       */
#define DRINKS_PER_RIDER    4   /* drinks each rider delivers during the shift      */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)   /* 12 = 3 x 4     */

#define EMPTY_SLOT          0       /* a counter space with no cup (drinks are numbered from 1) */
#define HANDLING_US         50000   /* 0.05 s a hand stays on the counter to put down or pick up
                                       a cup; without the mutex two people overlap in this gap */

/* Fixed timings in seconds, so every run tells the same story: the riders wait at
 * opening (counter empty), then the baristas work faster than the riders deliver,
 * so the counter fills up to 3 and a barista has to wait with a finished drink.
 * Both baristas use the same times, so they often reach the counter together,
 * which is exactly when the mutex matters. */
static const int make_time[DRINKS_PER_BARISTA] = {2, 1, 1, 1, 2, 2};   /* per drink */
static const int deliver_time[NUM_RIDERS]      = {3, 4, 5};            /* per rider */

/* Printed at the top of the output (brief item b). */
#define TEAM_IDS "AIT2504567, AIT2502151, AIT2504354, AIT2504353, AIT2504355"

/* ------------------------------------------------------------------------ */
/* Shared data  (every variable in this block is protected by counter_mutex)*/
/* ------------------------------------------------------------------------ */

static int counter[COUNTER_SIZE];   /* the pickup counter: drink number in each space;
                                       globals start at 0, so every space starts EMPTY_SLOT */
static int in  = 0;                 /* next space a barista puts a drink into   */
static int out = 0;                 /* next space a rider takes a drink from    */
static int on_counter = 0;          /* cups sitting on the counter right now    */

/* Statistics for the end-of-shift summary. */
static int drinks_made      = 0;    /* drinks baristas have put on the counter            */
static int drinks_delivered = 0;    /* real drinks riders have taken off the counter      */
static int max_on_counter   = 0;    /* most cups on the counter at one time (R1)          */
static int overflow_count   = 0;    /* R1 broken: drink put down with no free space       */
static int empty_take_count = 0;    /* R2 broken: rider reached for a drink not there     */

/* ------------------------------------------------------------------------ */
/* Synchronization objects                                                  */
/* ------------------------------------------------------------------------ */

static sem_t empty;                     /* counts FREE spaces on the counter; starts at 3 */
static sem_t full;                      /* counts drinks WAITING for pickup;  starts at 0 */
static pthread_mutex_t counter_mutex;   /* "one hand on the counter at a time"            */

/* R3 check: how many people have a hand on the counter right now. Atomic, so the
 * count stays correct even in the NO_MUTEX demo. With the mutex it never goes above 1. */
static atomic_int people_at_counter = 0;
static atomic_int clash_count       = 0;    /* R3 broken: a second person reached the busy counter */

static time_t start_time;               /* when the shop opened, for the [t= ] column */

/* ------------------------------------------------------------------------ */
/* Helpers                                                                  */
/* ------------------------------------------------------------------------ */

/* Print one event line, e.g.  [t= 3] Barista 1 | puts Drink 3 on counter  [ D1 ][ D3 ][ -- ]
 * The whole line goes out in ONE printf so lines from different threads never mix.
 * Pass show_counter = 1 only while holding counter_mutex, so the picture is consistent. */
static void log_event(const char *role, int id, const char *action, int show_counter)
{
    int t = (int)(time(NULL) - start_time);     /* seconds since the shop opened */

    if (!show_counter) {
        printf("[t=%2d] %-7s %d | %s\n", t, role, id, action);
        return;
    }

    char picture[64] = "";
    for (int i = 0; i < COUNTER_SIZE; i++) {
        char cup[16];
        if (counter[i] == EMPTY_SLOT)
            snprintf(cup, sizeof cup, "[ -- ]");
        else
            snprintf(cup, sizeof cup, "[ D%-2d]", counter[i]);
        strcat(picture, cup);
    }
    printf("[t=%2d] %-7s %d | %-36s %s\n", t, role, id, action, picture);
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
    int slot     = in;                  /* the space this barista uses                 */
    int occupant = counter[slot];       /* what is in that space now (should be empty) */

    if (occupant == EMPTY_SLOT) {
        on_counter++;                   /* normal case: a free space */
        snprintf(action, sizeof action, "puts Drink %d on counter", drink);
    } else if (atomic_load(&people_at_counter) > 1) {
        /* R3 broken: another barista is using this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: Drink %d lands on D%d", drink, occupant);
    } else {
        /* R1 broken: no free space, the barista put the drink down anyway. */
        overflow_count++;
        snprintf(action, sizeof action, "!! NO SPACE: Drink %d knocks off D%d", drink, occupant);
    }

    counter[slot] = drink;              /* put the cup down                          */
    usleep(HANDLING_US);                /* hand on the counter for a moment          */
    in = (slot + 1) % COUNTER_SIZE;     /* next drink goes in the next space, 2 -> 0 */

    drinks_made++;
    if (on_counter > max_on_counter)
        max_on_counter = on_counter;

    log_event("Barista", barista_id, action, 1);
}

/* A rider takes the oldest drink off the counter and returns its number,
 * or EMPTY_SLOT if there was nothing to take. If the space is empty, it says why:
 * another rider got there at the same moment (R3), or no drink was ready (R2). */
static int take_drink_from_counter(int rider_id)
{
    char action[64];
    int slot  = out;                    /* the space this rider takes from */
    int drink = counter[slot];          /* the cup this rider finds there  */

    if (drink != EMPTY_SLOT) {
        counter[slot] = EMPTY_SLOT;     /* normal case: the space is free again */
        on_counter--;
        drinks_delivered++;
        snprintf(action, sizeof action, "takes Drink %d", drink);
    } else if (atomic_load(&people_at_counter) > 1) {
        /* R3 broken: another rider is emptying this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: space already emptied");
    } else {
        /* R2 broken: the rider reached for a drink that is not there. */
        empty_take_count++;
        snprintf(action, sizeof action, "!! NOTHING READY: grabs nothing");
    }

    usleep(HANDLING_US);                /* hand on the counter for a moment        */
    out = (slot + 1) % COUNTER_SIZE;    /* next rider takes the next space, 2 -> 0 */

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
        sleep(make_time[k]);

        /* Step 2: wait for a free space on the counter: sem_wait(&empty).  (R1) */
        wait_for_free_space(id, drink);

        /* Step 3: only this barista touches the counter now.               (R3) */
        lock_counter();

        /* Step 4: put the drink into counter[in]. */
        place_drink_on_counter(id, drink);

        /* Step 5: hand off the counter. */
        unlock_counter();

        /* Step 6: one more drink is ready: sem_post(&full) wakes a waiting rider. */
        sem_post(&full);
    }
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

        /* Step 3: take the oldest drink from counter[out]. */
        int drink = take_drink_from_counter(id);

        /* Step 4: hand off the counter. */
        unlock_counter();

        /* Step 5: one more space is free: sem_post(&empty) wakes a waiting barista. */
        sem_post(&empty);

        /* Step 6: ride off and deliver the drink (no lock held). */
        sleep(deliver_time[id - 1]);
        if (drink != EMPTY_SLOT) {
            char action[64];
            snprintf(action, sizeof action, "delivers Drink %d to the customer", drink);
            log_event("Rider", id, action, 0);
        }
    }
    return NULL;
}

/* ------------------------------------------------------------------------ */
/* End-of-shift summary                                                     */
/* ------------------------------------------------------------------------ */

/* Print the summary and return 1 if every rule held, otherwise 0.
 * Called after pthread_join, so no thread is touching the shared data any more. */
static int print_summary(void)
{
    int clashes = atomic_load(&clash_count);

    int r1_ok = max_on_counter <= COUNTER_SIZE && overflow_count == 0;
    int r2_ok = empty_take_count == 0;
    int r3_ok = clashes == 0;
    int r4_ok = drinks_made == TOTAL_DRINKS && drinks_delivered == TOTAL_DRINKS
                && on_counter == 0;         /* nothing left behind on the counter */
    int all_ok = r1_ok && r2_ok && r3_ok && r4_ok;

    printf("\n================ END-OF-SHIFT SUMMARY ================\n");
    printf("  Drinks made              : %d / %d\n", drinks_made, TOTAL_DRINKS);
    printf("  Drinks delivered         : %d / %d\n", drinks_delivered, TOTAL_DRINKS);
    printf("  Most cups on counter     : %d (limit %d)\n", max_on_counter, COUNTER_SIZE);
    printf("  Put on a full counter    : %d\n", overflow_count);
    printf("  Taken from empty counter : %d\n", empty_take_count);
    printf("  Two people at counter    : %d\n", clashes);
    printf("\n");
    printf("  R1 at most %d cups on counter    : %s\n", COUNTER_SIZE, r1_ok ? "kept" : "BROKEN");
    printf("  R2 never take from empty        : %s\n", r2_ok ? "kept" : "BROKEN");
    printf("  R3 one hand at a time           : %s\n", r3_ok ? "kept" : "BROKEN");
    printf("  R4 %d made, each delivered once : %s\n", TOTAL_DRINKS, r4_ok ? "kept" : "BROKEN");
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

    printf("%s\n", TEAM_IDS);           /* student IDs first (brief item b) */
    printf("CST306 Group Project - Bubble Tea Shop Pickup Counter\n");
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

    /* empty = all 3 spaces free, full = no drinks ready yet, mutex = nobody at the counter. */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0 ||
        sem_init(&full, 0, 0) != 0 ||
        pthread_mutex_init(&counter_mutex, NULL) != 0) {
        perror("could not set up semaphores/mutex (sem_init needs Linux, not macOS)");
        return EXIT_FAILURE;
    }

    start_time = time(NULL);            /* the shop opens now */

    /* Everybody starts work: 2 baristas and 3 riders = 5 threads. */
    for (int i = 0; i < NUM_BARISTAS; i++) {
        barista_ids[i] = i + 1;
        pthread_create(&barista_threads[i], NULL, barista, &barista_ids[i]);
    }
    for (int i = 0; i < NUM_RIDERS; i++) {
        rider_ids[i] = i + 1;
        pthread_create(&rider_threads[i], NULL, rider, &rider_ids[i]);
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

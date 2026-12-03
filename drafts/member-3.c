/*
 * bubbletea.c  -  CST306 Group Project: Semaphore Application (with Mutex)
 *
 * SCENARIO
 *   A bubble tea shop has a pickup counter that holds only 3 cups.
 *   2 baristas make drinks and put them on the counter.
 *   3 delivery riders (GrabFood / foodpanda style) take drinks off the counter
 *   and deliver them. Every person is one thread (5 threads in total).
 *   This is the classic producer-consumer problem.
 *
 * REAL LIFE  ->  CODE
 *   Baristas (producers)             barista() threads     2, make 6 drinks each
 *   Delivery riders (consumers)      rider() threads       3, deliver 4 drinks each
 *   Pickup counter (shared resource) counter[COUNTER_SIZE] 3 spaces
 *   Free spaces on the counter       semaphore  empty      starts at 3
 *   Drinks waiting for pickup        semaphore  full       starts at 0
 *   Only one hand on the counter     mutex      counter_mutex
 *
 * RULES THE PROGRAM MUST KEEP
 *   R1  Never more than 3 drinks on the counter (a barista waits if it is full).
 *   R2  A rider never takes from an empty counter (a rider waits for a drink).
 *   R3  Only one person touches the counter at a time (no two drinks in the
 *       same space, no drink taken twice).
 *   R4  Every drink made is delivered exactly once; the program ends by itself.
 *
 * BUILD (Linux)
 *   gcc bubbletea.c -o bubbletea -pthread -Wall
 *
 * FAILURE DEMOS (each removes ONE synchronization line, normal code stays clean)
 *   gcc bubbletea.c -o demo1 -pthread -Wall -DNO_EMPTY    breaks R1
 *   gcc bubbletea.c -o demo2 -pthread -Wall -DNO_FULL     breaks R2
 *   gcc bubbletea.c -o demo3 -pthread -Wall -DNO_MUTEX    breaks R3
 *
 * KEY RULE
 *   Always sem_wait() BEFORE locking the mutex and sem_post() AFTER unlocking.
 *   A thread that waits while holding the mutex blocks everyone else out of the
 *   counter, so nobody can ever free a space or add a drink: deadlock.
 */

#define _POSIX_C_SOURCE 200809L   /* clock_gettime, nanosleep, rand_r */

#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ------------------------------------------------------------------------ */
/* Constants                                                                */
/* ------------------------------------------------------------------------ */

#define NUM_BARISTAS        2   /* baristas (producer threads) working today        */
#define NUM_RIDERS          3   /* delivery riders (consumer threads) waiting       */
#define COUNTER_SIZE        3   /* cups the pickup counter can hold at once         */
#define DRINKS_PER_BARISTA  6   /* drinks each barista makes during the shift       */
#define DRINKS_PER_RIDER    4   /* drinks each rider delivers during the shift      */

/* Total drinks the shop makes in one run (and must deliver, rule R4). */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)

/* Value stored in a counter space that holds no cup. */
#define EMPTY_SLOT          0

/* Time is simulated: 1 tick = 1 shop minute = TICK_MS real milliseconds. */
#define TICK_MS             100

/* How long a barista takes to make one drink, in ticks. */
#define BARISTA_MIN_TICKS   1
/* How long a rider takes to deliver one drink, in ticks (slower than the baristas,
 * so the counter fills up and baristas have to wait). */
#define RIDER_MIN_TICKS     5
#define RIDER_MAX_TICKS     7

#ifdef NO_MUTEX
/* Demo 3 only: both baristas always finish at the same moment, so they reach the
 * counter together and the missing mutex shows up every single run. */
#define BARISTA_MAX_TICKS   1
/* Demo 3 only: how long a thread is slowed down between "looking at the counter"
 * and "changing the counter". This only widens the gap in which the race happens. */
#define RACE_WINDOW_MS      20
#else
#define BARISTA_MAX_TICKS   2
#endif

/* Everyone must be able to see the same total, otherwise rule R4 could never hold. */
_Static_assert(NUM_BARISTAS * DRINKS_PER_BARISTA == NUM_RIDERS * DRINKS_PER_RIDER,
               "drinks made must equal drinks delivered");

/* Team member IDs printed at the top of the output (brief item b).
 * TODO: replace the placeholders with the real student IDs. */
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

/* Statistics used by the end-of-run PASS/FAIL summary. */
static int drinks_made      = 0;    /* drinks baristas have put on the counter (also the order number) */
static int drinks_delivered = 0;    /* drinks riders have taken off the counter                        */
static int on_counter       = 0;    /* drinks on the counter right now                                 */
static int max_on_counter   = 0;    /* most drinks on the counter at one time                          */
static int overflow_count   = 0;    /* R1 broken: drink put on a full counter                          */
static int empty_take_count = 0;    /* R2 broken: rider reached for a drink that was not there         */
static int clash_count      = 0;    /* R3 broken: two drinks in one space, or one drink taken twice    */

/* ------------------------------------------------------------------------ */
/* Synchronization objects                                                  */
/* ------------------------------------------------------------------------ */

static sem_t empty;                 /* counts FREE spaces on the counter; starts at COUNTER_SIZE */
static sem_t full;                  /* counts drinks WAITING for pickup;  starts at 0            */
static pthread_mutex_t counter_mutex = PTHREAD_MUTEX_INITIALIZER;   /* "one hand on the counter" */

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

/* Sleep for a random whole number of ticks between min_ticks and max_ticks.
 * Used for "making a drink" and "delivering a drink". */
static void sleep_random_ticks(unsigned int *seed, int min_ticks, int max_ticks)
{
    int ticks = min_ticks + (int)(rand_r(seed) % (unsigned int)(max_ticks - min_ticks + 1));
    sleep_ms((long)ticks * TICK_MS);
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

/* Print one event line:  [t= 3] Barista 1 | puts Drink 4 on counter [ D2 ][ D4 ][ -- ]
 * The whole line goes out in ONE printf so lines from different threads never mix.
 * Pass show_counter = 1 only while holding counter_mutex, so the picture is consistent. */
static void log_event(const char *role, int id, const char *action, int show_counter)
{
    char picture[64] = "";
    if (show_counter)
        format_counter(picture, sizeof picture);
    printf("[t=%2d] %-7s %d | %-28s %s\n", elapsed_ticks(), role, id, action, picture);
}

/* ------------------------------------------------------------------------ */
/* Counter operations (called ONLY while the caller holds counter_mutex)    */
/* ------------------------------------------------------------------------ */

#ifdef NO_MUTEX
#define RACE_WINDOW()  sleep_ms(RACE_WINDOW_MS)   /* demo 3: widen the race so it always shows */
#else
#define RACE_WINDOW()  ((void)0)                  /* normal build: no gap at all               */
#endif

/* A barista puts a new drink into the next free space of the counter.
 * It also checks R1 and R3 so the summary can report a PASS or FAIL. */
static void place_drink_on_counter(int barista_id)
{
    char action[64];
    int drink    = ++drinks_made;          /* order number of the new drink                     */
    int slot     = in_index;               /* the space this barista is about to use            */
    int occupant = counter[slot];          /* what is in that space right now (should be empty) */

    RACE_WINDOW();

    if (occupant != EMPTY_SLOT) {
        /* R1 broken: the counter was full and the barista put the drink down anyway. */
        overflow_count++;
        snprintf(action, sizeof action, "OVERFLOW! Drink %d crushes D%d", drink, occupant);
    } else if (counter[slot] != EMPTY_SLOT) {
        /* R3 broken: another barista used this space while we were not looking. */
        clash_count++;
        snprintf(action, sizeof action, "CLASH! Drink %d lands on D%d", drink, counter[slot]);
    } else {
        /* Normal case: a free space, nobody else touched it. */
        on_counter++;
        snprintf(action, sizeof action, "puts Drink %d on counter", drink);
    }

    counter[slot] = drink;                          /* put the cup down                 */
    in_index = (slot + 1) % COUNTER_SIZE;           /* next barista uses the next space */

    if (on_counter > max_on_counter)
        max_on_counter = on_counter;

    log_event("Barista", barista_id, action, 1);
}

/* A rider takes the oldest drink off the counter.
 * Returns the drink number, or EMPTY_SLOT if there was nothing valid to take.
 * It also checks R2 and R3 so the summary can report a PASS or FAIL. */
static int take_drink_from_counter(int rider_id)
{
    char action[64];
    int slot  = out_index;                 /* the space this rider is about to empty         */
    int drink = counter[slot];             /* the drink this rider sees there                */

    RACE_WINDOW();

    if (drink == EMPTY_SLOT) {
        /* R2 broken: the rider reached for a drink that does not exist. */
        empty_take_count++;
        snprintf(action, sizeof action, "NOTHING THERE! grabs air");
    } else if (counter[slot] != drink) {
        /* R3 broken: another rider already took this very drink. */
        clash_count++;
        snprintf(action, sizeof action, "CLASH! Drink %d already taken", drink);
        drink = EMPTY_SLOT;
    } else {
        /* Normal case: a real drink, nobody else touched it. */
        counter[slot] = EMPTY_SLOT;                 /* the space is free again          */
        on_counter--;
        drinks_delivered++;                         /* counted when it leaves the counter */
        snprintf(action, sizeof action, "takes Drink %d", drink);
    }

    out_index = (slot + 1) % COUNTER_SIZE;          /* next rider takes the next drink  */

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
    unsigned int seed = (unsigned int)time(NULL) * 31u + (unsigned int)id;

    for (int made = 0; made < DRINKS_PER_BARISTA; made++) {

        /* Make the drink first, away from the counter (takes a few shop minutes). */
        sleep_random_ticks(&seed, BARISTA_MIN_TICKS, BARISTA_MAX_TICKS);

#ifndef NO_EMPTY
        /* Wait for a FREE SPACE on the counter (empty > 0).
         * Real life: the barista stands with the finished cup until a space opens up.
         * sem_trywait fails only when the counter is full, so we can say we are waiting. */
        if (sem_trywait(&empty) != 0) {
            log_event("Barista", id, "waits: counter is full", 0);
            sem_wait(&empty);               /* really wait; a rider's sem_post wakes us */
        }
#endif

#ifndef NO_MUTEX
        pthread_mutex_lock(&counter_mutex);     /* only one hand on the counter now */
#endif

        place_drink_on_counter(id);             /* write into counter[in_index]     */

#ifndef NO_MUTEX
        pthread_mutex_unlock(&counter_mutex);   /* hand off the counter             */
#endif

        sem_post(&full);                        /* one more drink is ready: wake a waiting rider */
    }
    return NULL;
}

/* Rider thread (consumer): delivers DRINKS_PER_RIDER drinks, one at a time.
 * arg points to this rider's number (1..NUM_RIDERS). */
static void *rider(void *arg)
{
    int id = *(int *)arg;
    unsigned int seed = (unsigned int)time(NULL) * 17u + (unsigned int)id + 100u;

    for (int delivered = 0; delivered < DRINKS_PER_RIDER; delivered++) {

#ifndef NO_FULL
        /* Wait for a DRINK TO BE READY (full > 0).
         * Real life: the rider waits at the counter until a barista puts a cup down.
         * sem_trywait fails only when the counter is empty, so we can say we are waiting. */
        if (sem_trywait(&full) != 0) {
            log_event("Rider", id, "waits: no drink ready", 0);
            sem_wait(&full);                /* really wait; a barista's sem_post wakes us */
        }
#endif

#ifndef NO_MUTEX
        pthread_mutex_lock(&counter_mutex);     /* only one hand on the counter now */
#endif

        take_drink_from_counter(id);            /* read and clear counter[out_index] */

#ifndef NO_MUTEX
        pthread_mutex_unlock(&counter_mutex);   /* hand off the counter              */
#endif

        sem_post(&empty);                       /* one more space is free: wake a waiting barista */

        /* Ride off and deliver the drink (takes a few shop minutes). */
        sleep_random_ticks(&seed, RIDER_MIN_TICKS, RIDER_MAX_TICKS);
    }
    return NULL;
}

/* ------------------------------------------------------------------------ */
/* End-of-run summary                                                       */
/* ------------------------------------------------------------------------ */

/* Count the cups really sitting on the counter right now (used after all threads end). */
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
    printf("  %-24s %-12s %s\n", label, detail, ok ? "PASS" : "FAIL");
    return ok;
}

/* Print the summary and return 1 if every rule held, otherwise 0.
 * Called after pthread_join, so no thread is touching the shared data any more. */
static int print_summary(void)
{
    char detail[32];
    int cups_left = count_cups_left_on_counter();
    int r1_ok, r2_ok, r3_ok, r4_ok;

    printf("\n========== END-OF-RUN SUMMARY ==========\n");

    snprintf(detail, sizeof detail, "%d / %d", drinks_made, TOTAL_DRINKS);
    int made_ok = report_check("Drinks made", drinks_made == TOTAL_DRINKS, detail);

    snprintf(detail, sizeof detail, "%d / %d", drinks_delivered, TOTAL_DRINKS);
    int delivered_ok = report_check("Drinks delivered", drinks_delivered == TOTAL_DRINKS, detail);

    snprintf(detail, sizeof detail, "%d (max %d)", max_on_counter, COUNTER_SIZE);
    int max_ok = report_check("Most on counter at once", max_on_counter <= COUNTER_SIZE, detail);

    snprintf(detail, sizeof detail, "%d", overflow_count);
    int overflow_ok = report_check("Full-counter overflows", overflow_count == 0, detail);

    snprintf(detail, sizeof detail, "%d", empty_take_count);
    int empty_ok = report_check("Takes from empty counter", empty_take_count == 0, detail);

    snprintf(detail, sizeof detail, "%d", clash_count);
    int clash_ok = report_check("Clashes", clash_count == 0, detail);

    snprintf(detail, sizeof detail, "%d", cups_left);
    int left_ok = report_check("Cups left on counter", cups_left == 0, detail);

    r1_ok = max_ok && overflow_ok;                          /* R1: never above 3 cups          */
    r2_ok = empty_ok;                                       /* R2: never take from empty       */
    r3_ok = clash_ok;                                       /* R3: one hand at a time          */
    r4_ok = made_ok && delivered_ok && left_ok;             /* R4: every drink delivered once  */

    printf("\n  R1 (max 3 on counter) : %s\n", r1_ok ? "kept" : "BROKEN");
    printf("  R2 (no take if empty) : %s\n", r2_ok ? "kept" : "BROKEN");
    printf("  R3 (one at a time)    : %s\n", r3_ok ? "kept" : "BROKEN");
    printf("  R4 (12 made = 12 sent): %s\n", r4_ok ? "kept" : "BROKEN");

    int all_ok = r1_ok && r2_ok && r3_ok && r4_ok;
    printf("\n  RESULT: %s\n", all_ok ? "PASS" : "FAIL");
    return all_ok;
}

/* ------------------------------------------------------------------------ */
/* main                                                                     */
/* ------------------------------------------------------------------------ */

int main(void)
{
    pthread_t barista_threads[NUM_BARISTAS];
    pthread_t rider_threads[NUM_RIDERS];
    int barista_ids[NUM_BARISTAS];
    int rider_ids[NUM_RIDERS];

    /* Team member IDs first (brief item b). */
    for (int i = 0; i < NUM_TEAM_MEMBERS; i++)
        printf("%s%s", team_ids[i], (i < NUM_TEAM_MEMBERS - 1) ? ", " : "\n");
    printf("Bubble Tea Shop: %d baristas, %d riders, %d-cup counter, %d drinks\n\n",
           NUM_BARISTAS, NUM_RIDERS, COUNTER_SIZE, TOTAL_DRINKS);

    /* Open the shop: the counter starts with every space empty. */
    for (int i = 0; i < COUNTER_SIZE; i++)
        counter[i] = EMPTY_SLOT;

    /* empty = all spaces free at opening; full = no drinks yet; mutex = nobody touching it. */
    sem_init(&empty, 0, COUNTER_SIZE);
    sem_init(&full, 0, 0);
    pthread_mutex_init(&counter_mutex, NULL);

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
#include <pthread.h>
#include <semaphore.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

/* Shop settings */

#define NUM_BARISTAS        2   /* number of baristas (producer threads) */
#define NUM_RIDERS          3   /* number of delivery riders (consumer threads) */
#define COUNTER_SIZE        3   /* how many cups the pickup counter can hold at once */
#define DRINKS_PER_BARISTA  6   /* drinks each barista makes during the shift */
#define DRINKS_PER_RIDER    4   /* drinks each rider delivers during the shift */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)   /* 12 drinks, the same as 3 riders x 4 */

#define EMPTY_SLOT          0       /* value of a counter space with no cup (drinks are numbered from 1) */
#define HANDLING_US         50000   /* 0.05 seconds that a person's hand stays on the counter while
                                       putting down or picking up a cup. Without the mutex, two people
                                       can overlap during this time, which makes demo 3 fail every run. */

/* Fixed times in seconds, so every run tells the same story.
 * At opening the counter is empty, so the riders wait. Then the baristas work
 * faster than the riders can deliver, so the counter fills up to 3 and a barista
 * has to wait with a finished drink.
 * Both baristas use the same times, so they often reach the counter at the same
 * moment. That is exactly when the mutex is needed. */
static const int make_time[DRINKS_PER_BARISTA] = {2, 1, 1, 1, 2, 2};   /* seconds to make each drink */
static const int deliver_time[NUM_RIDERS]      = {3, 4, 5};            /* seconds each rider needs to deliver */

/* Student IDs, printed at the top of the output as the brief requires. */
#define TEAM_IDS "AIT2504567, AIT2502151, AIT2504354, AIT2504353, AIT2504355"

/* Shared data.
 * All 5 threads use these variables, so they are only changed while holding
 * counter_mutex. */

static int counter[COUNTER_SIZE];   /* the pickup counter: the drink number in each space.
                                       Global variables start at 0, so every space starts empty. */
static int in  = 0;                 /* the next space a barista puts a drink into */
static int out = 0;                 /* the next space a rider takes a drink from */
static int on_counter = 0;          /* how many cups are on the counter right now */

/* Numbers for the summary at the end of the shift. */
static int drinks_made      = 0;    /* drinks the baristas have put on the counter */
static int drinks_delivered = 0;    /* real drinks the riders have taken off the counter */
static int max_on_counter   = 0;    /* the most cups on the counter at one time (for R1) */
static int overflow_count   = 0;    /* times a drink was put down with no free space (R1 broken) */
static int empty_take_count = 0;    /* times a rider reached for a drink that was not there (R2 broken) */

/* Synchronization objects */

static sem_t empty;                     /* counts the free spaces on the counter, starts at 3 */
static sem_t full;                      /* counts the drinks waiting for pickup, starts at 0 */
static pthread_mutex_t counter_mutex;   /* makes sure only one person touches the counter at a time */

/* These two variables check rule R3: how many people have a hand on the counter.
 * In the normal program they only change while holding counter_mutex, so
 * people_at_counter never goes above 1. In demo 3 the mutex is removed on
 * purpose, and these variables show that two people reached the counter together. */
static int people_at_counter = 0;   /* how many people are touching the counter right now */
static int clash_count       = 0;   /* times a second person reached the counter while it was busy (R3 broken) */

static time_t start_time;           /* when the shop opened, used for the [t= ] times */

/* Helper functions */

/* Prints one line of the event log, for example:
 *   [t= 3] Barista 1 | puts Drink 3 on counter  [ D1 ][ D3 ][ -- ]
 * The whole line is printed with one printf, so lines from different threads
 * never get mixed together.
 * Only set show_counter to 1 while holding counter_mutex, so the picture of the
 * counter is correct. */
static void log_event(const char *role, int id, const char *action, int show_counter)
{
    int t = (int)(time(NULL) - start_time);     /* seconds since the shop opened */

    if (!show_counter) {
        printf("[t=%2d] %-7s %d | %s\n", t, role, id, action);
        return;
    }

    char picture[64] = "";              /* text picture of the 3 spaces, about 18 characters */
    for (int i = 0; i < COUNTER_SIZE; i++) {
        char cup[16];                   /* text for one space, for example "[ D3 ]" */
        if (counter[i] == EMPTY_SLOT)
            snprintf(cup, sizeof cup, "[ -- ]");
        else
            snprintf(cup, sizeof cup, "[ D%-2d]", counter[i]);
        strcat(picture, cup);
    }
    printf("[t=%2d] %-7s %d | %-36s %s\n", t, role, id, action, picture);
}

/* Takes the counter, so only one person touches it at a time (rule R3).
 * In demo 3 the lock is switched off, and the head count shows the clash. */
static void lock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_lock(&counter_mutex);     /* wait until nobody else is at the counter */
#endif
    if (people_at_counter > 0)          /* someone else is already at the counter */
        clash_count++;
    people_at_counter++;                /* this person's hand is now on the counter */
}

/* Hands the counter over to the next person. */
static void unlock_counter(void)
{
    people_at_counter--;                /* this person's hand leaves the counter */
#ifndef NO_MUTEX
    pthread_mutex_unlock(&counter_mutex);   /* let the next person use the counter */
#endif
}

/* A barista with a finished drink waits for a free space on the counter (rule R1).
 * sem_trywait only fails when the counter is full, so we can print that the
 * barista is waiting before we really wait.
 * Demo 1 removes this wait. */
static void wait_for_free_space(int id, int drink)
{
#ifndef NO_EMPTY
    if (sem_trywait(&empty) != 0) {     /* no free space right now, the counter is full */
        char action[64];
        snprintf(action, sizeof action, "counter FULL, waits with Drink %d", drink);
        log_event("Barista", id, action, 0);
        sem_wait(&empty);           /* sleep until a rider frees a space */
    }
#endif
}

/* A rider waits until a drink is ready on the counter (rule R2).
 * sem_trywait only fails when no drink is waiting, so we can print that the
 * rider is waiting before we really wait.
 * Demo 2 removes this wait. */
static void wait_for_drink(int id)
{
#ifndef NO_FULL
    if (sem_trywait(&full) != 0) {      /* no drink ready right now, the counter is empty */
        log_event("Rider", id, "counter EMPTY, waits for a drink", 0);
        sem_wait(&full);            /* sleep until a barista puts a drink down */
    }
#endif
}

/* Counter operations.
 * The two functions below are only called while the caller holds counter_mutex. */

/* A barista puts a drink into the next space on the counter.
 * If that space still holds a cup, something went wrong, and the message says why:
 * either another person is at the counter at the same moment (R3 broken), or
 * the counter had no free space at all (R1 broken). */
static void place_drink_on_counter(int barista_id, int drink)
{
    char action[64];                    /* text of the log message */
    int slot     = in;                  /* the space this barista uses */
    int occupant = counter[slot];       /* what is in that space now (it should be empty) */

    if (occupant == EMPTY_SLOT) {
        on_counter++;                   /* normal case: the space was free */
        snprintf(action, sizeof action, "puts Drink %d on counter", drink);
    } else if (people_at_counter > 1) {
        /* R3 broken: another barista is using this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: Drink %d lands on D%d", drink, occupant);
    } else {
        /* R1 broken: there was no free space, but the barista put the drink down anyway. */
        overflow_count++;
        snprintf(action, sizeof action, "!! NO SPACE: Drink %d knocks off D%d", drink, occupant);
    }

    counter[slot] = drink;              /* put the cup down */
    usleep(HANDLING_US);                /* the hand stays on the counter for a moment */
    in = (slot + 1) % COUNTER_SIZE;     /* the next drink goes in the next space, and after space 2 it wraps back to 0 */

    drinks_made++;
    if (on_counter > max_on_counter)
        max_on_counter = on_counter;

    log_event("Barista", barista_id, action, 1);
}

/* A rider takes the oldest drink off the counter and returns its number.
 * It returns EMPTY_SLOT if there was nothing to take. If the space is empty,
 * something went wrong, and the message says why: either another rider got
 * there at the same moment (R3 broken), or no drink was ready (R2 broken). */
static int take_drink_from_counter(int rider_id)
{
    char action[64];                    /* text of the log message */
    int slot  = out;                    /* the space this rider takes from */
    int drink = counter[slot];          /* the cup this rider finds there */

    if (drink != EMPTY_SLOT) {
        counter[slot] = EMPTY_SLOT;     /* normal case: the space is free again */
        on_counter--;
        drinks_delivered++;
        snprintf(action, sizeof action, "takes Drink %d", drink);
    } else if (people_at_counter > 1) {
        /* R3 broken: another rider is emptying this same space right now. */
        snprintf(action, sizeof action, "!! CLASH: space already emptied");
    } else {
        /* R2 broken: the rider reached for a drink that is not there. */
        empty_take_count++;
        snprintf(action, sizeof action, "!! NOTHING READY: grabs nothing");
    }

    usleep(HANDLING_US);                /* the hand stays on the counter for a moment */
    out = (slot + 1) % COUNTER_SIZE;    /* the next rider takes from the next space, and after space 2 it wraps back to 0 */

    log_event("Rider", rider_id, action, 1);
    return drink;
}

/* Threads */

/* The barista thread (producer). It makes DRINKS_PER_BARISTA drinks, one at a time.
 * arg points to this barista's number. */
static void *barista(void *arg)
{
    int id = *(int *)arg;               /* this barista's number: 1 or 2 */

    for (int k = 0; k < DRINKS_PER_BARISTA; k++) {
        /* The order number: barista 1 makes drinks 1, 3, 5 and so on,
         * and barista 2 makes drinks 2, 4, 6 and so on. */
        int drink = id + NUM_BARISTAS * k;

        /* Step 1: make the drink away from the counter. No lock is held,
         * so everyone else can keep working. */
        sleep(make_time[k]);

        /* Step 2: wait for a free space on the counter with sem_wait(&empty). (R1) */
        wait_for_free_space(id, drink);

        /* Step 3: lock the counter, so only this barista touches it. (R3) */
        lock_counter();

        /* Step 4: put the drink into counter[in]. */
        place_drink_on_counter(id, drink);

        /* Step 5: unlock the counter for the next person. */
        unlock_counter();

        /* Step 6: one more drink is ready. sem_post(&full) wakes up a waiting rider. */
        sem_post(&full);
    }
    return NULL;
}

/* The rider thread (consumer). It delivers DRINKS_PER_RIDER drinks, one at a time.
 * arg points to this rider's number. */
static void *rider(void *arg)
{
    int id = *(int *)arg;               /* this rider's number: 1, 2 or 3 */

    for (int k = 0; k < DRINKS_PER_RIDER; k++) {
        /* Step 1: wait until a drink is ready with sem_wait(&full). (R2) */
        wait_for_drink(id);

        /* Step 2: lock the counter, so only this rider touches it. (R3) */
        lock_counter();

        /* Step 3: take the oldest drink from counter[out]. */
        int drink = take_drink_from_counter(id);

        /* Step 4: unlock the counter for the next person. */
        unlock_counter();

        /* Step 5: one more space is free. sem_post(&empty) wakes up a waiting barista. */
        sem_post(&empty);

        /* Step 6: ride off and deliver the drink. No lock is held. */
        sleep(deliver_time[id - 1]);
        if (drink != EMPTY_SLOT) {
            char action[64];            /* text of the log message */
            snprintf(action, sizeof action, "delivers Drink %d to the customer", drink);
            log_event("Rider", id, action, 0);
        }
    }
    return NULL;
}

/* End-of-shift summary */

/* Prints the summary and returns 1 if every rule was kept, or 0 if not.
 * It is called after pthread_join, so no thread is using the shared data any more. */
static int print_summary(void)
{
    int r1_ok = max_on_counter <= COUNTER_SIZE && overflow_count == 0;
    int r2_ok = empty_take_count == 0;
    int r3_ok = clash_count == 0;
    /* R4 is checked with totals: all 12 drinks were made, 12 real drinks were taken
     * off the counter, and nothing was left behind. Together with R3 (never two
     * people at the counter), this means no drink was lost or taken twice. */
    int r4_ok = drinks_made == TOTAL_DRINKS && drinks_delivered == TOTAL_DRINKS
                && on_counter == 0;         /* nothing left behind on the counter */
    int all_ok = r1_ok && r2_ok && r3_ok && r4_ok;

    printf("\n================ END-OF-SHIFT SUMMARY ================\n");
    printf("  Drinks made              : %d / %d\n", drinks_made, TOTAL_DRINKS);
    printf("  Drinks delivered         : %d / %d\n", drinks_delivered, TOTAL_DRINKS);
    printf("  Most cups on counter     : %d (limit %d)\n", max_on_counter, COUNTER_SIZE);
    printf("  Put on a full counter    : %d\n", overflow_count);
    printf("  Taken from empty counter : %d\n", empty_take_count);
    printf("  Two people at counter    : %d\n", clash_count);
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

/* main */

/* Opens the shop. It prints the student IDs, sets up the 2 semaphores and the
 * mutex, starts the 2 barista threads and 3 rider threads, waits until all 5
 * have finished, prints the summary and then cleans up.
 * It returns EXIT_SUCCESS if the result is PASS, and EXIT_FAILURE if it is FAIL. */
int main(void)
{
    pthread_t barista_threads[NUM_BARISTAS];    /* handles for the 2 barista threads */
    pthread_t rider_threads[NUM_RIDERS];        /* handles for the 3 rider threads */
    int barista_ids[NUM_BARISTAS];      /* each thread gets its own id variable */
    int rider_ids[NUM_RIDERS];

    printf("%s\n", TEAM_IDS);           /* student IDs first, as the brief requires */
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

    /* Set up the semaphores and the mutex:
     * empty starts at 3 because all 3 spaces are free,
     * full starts at 0 because no drinks are ready yet,
     * and the mutex starts unlocked because nobody is at the counter. */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0 ||
        sem_init(&full, 0, 0) != 0 ||
        pthread_mutex_init(&counter_mutex, NULL) != 0) {
        perror("could not set up semaphores/mutex (sem_init needs Linux, not macOS)");
        return EXIT_FAILURE;
    }

    start_time = time(NULL);            /* the shop opens now */

    /* Everyone starts work: 2 baristas and 3 riders, 5 threads in total. */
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

    /* Clean up: free the semaphores and the mutex. */
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);

    return passed ? EXIT_SUCCESS : EXIT_FAILURE;   /* the exit code lets a test loop detect a FAIL */
}

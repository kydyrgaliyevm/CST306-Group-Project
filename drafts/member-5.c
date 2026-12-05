/*
 * ===========================================================================
 *  CST306 Operating Systems - Group Project
 *  Title   : Bubble Tea Shop Pickup Counter - Semaphores with Mutex
 *  Group   : edit STUDENT_IDS below with all members' student IDs
 *
 *  PROBLEM
 *  A bubble tea shop has a pickup counter that holds only 3 cups.
 *  2 baristas make drinks and put them on the counter; 3 delivery riders
 *  (GrabFood / foodpanda) take them off and deliver them to customers.
 *  The program must keep 4 rules:
 *
 *    R1. Never more than 3 drinks on the counter. A barista with a
 *        finished drink waits if it is full.
 *    R2. A rider never takes from an empty counter. A rider waits until
 *        a drink is ready.
 *    R3. Only one person touches the counter at a time, so no two drinks
 *        land in the same space and no drink is taken twice.
 *    R4. Every drink made is delivered exactly once, and the program ends
 *        on its own (12 made, 12 delivered).
 *
 *  MAPPING (real life  ->  code)
 *    Baristas (producers)              -> barista() threads, 2 of them
 *    Delivery riders (consumers)       -> rider() threads, 3 of them
 *    Pickup counter (shared resource)  -> counter[COUNTER_SIZE]
 *    Free spaces on the counter        -> semaphore empty  (starts at 3)
 *    Drinks waiting for pickup         -> semaphore full   (starts at 0)
 *    Only one hand on the counter      -> counter_mutex
 *
 *  CLASSIC OS PROBLEM : Producer-Consumer (bounded buffer)
 *
 *  Compile : gcc bubbletea.c -o bubbletea -pthread -Wall
 *  Run     : ./bubbletea
 *
 *  FAILURE DEMOS (each removes ONE piece of synchronization):
 *    gcc bubbletea.c -o demo_no_empty -pthread -Wall -DNO_EMPTY   (breaks R1)
 *    gcc bubbletea.c -o demo_no_full  -pthread -Wall -DNO_FULL    (breaks R2)
 *    gcc bubbletea.c -o demo_no_mutex -pthread -Wall -DNO_MUTEX   (breaks R3)
 * ===========================================================================
 */

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <time.h>
#include <pthread.h>
#include <semaphore.h>

/* ------------------------- Scenario settings ---------------------------- */
#define NUM_BARISTAS        2   /* producers: staff who make drinks           */
#define NUM_RIDERS          3   /* consumers: delivery riders                 */
#define COUNTER_SIZE        3   /* cups that fit on the pickup counter        */
#define DRINKS_PER_BARISTA  6   /* each barista makes 6 drinks                */
#define DRINKS_PER_RIDER    4   /* each rider delivers 4 drinks               */
#define TOTAL_DRINKS (NUM_BARISTAS * DRINKS_PER_BARISTA)  /* 12 drinks        */
#define EMPTY_SPACE         0   /* value of a counter space with no cup       */
#define HAND_TIME_US   100000   /* 0.1 s to put down or pick up a cup. It
                                   happens while touching the counter, so
                                   without the mutex two people can overlap
                                   (this makes the NO_MUTEX demo reliable)    */

/* Printed at the very top of the output, as required by the brief */
static const char *STUDENT_IDS =
    "CST 1234567, CST 7654321, CST 1111111, CST 2222222, CST 3333333";

/* Fixed timings in seconds, so every run tells the same story:
 * riders wait at opening (counter empty), then the baristas work faster
 * than the riders deliver, so the counter fills and baristas must wait.  */
static const int make_time[DRINKS_PER_BARISTA]  = {2, 1, 1, 1, 2, 2}; /* both baristas */
static const int deliver_time[NUM_RIDERS]       = {3, 4, 5};          /* per rider     */

/* ------------------ Shared data (the critical resource) ----------------- */
/* Everything in this block is shared by all 5 threads, so it may only be
 * read or changed while holding counter_mutex.                            */
int counter[COUNTER_SIZE];      /* drink number in each space, or EMPTY_SPACE */
int in  = 0;                    /* next space a barista puts a cup into       */
int out = 0;                    /* next space a rider takes a cup from        */
int drinks_on_counter = 0;      /* cups on the counter right now              */

/* Statistics for the summary (also protected by counter_mutex) */
int drinks_made      = 0;       /* cups put on the counter                    */
int drinks_delivered = 0;       /* real cups delivered to customers           */
int max_on_counter   = 0;       /* most cups on the counter at once (R1)      */
int phantom_pickups  = 0;       /* rider took from an empty space (R2)        */
int overflow_drinks  = 0;       /* cup put on a FULL counter (R1)             */
int covered_drinks   = 0;       /* cup put on a space still in use (R3)       */
int times_delivered[TOTAL_DRINKS + 1];  /* how often each drink was delivered (R4) */

/* ---------------------- Synchronization objects ------------------------- */
sem_t empty;                    /* free spaces on the counter (starts at 3)   */
sem_t full;                     /* drinks waiting for pickup  (starts at 0)   */
pthread_mutex_t counter_mutex;  /* only one hand on the counter at a time     */

time_t start_time;              /* when the shop opened, for [t= n]           */

/* ---------------------------- Helpers ----------------------------------- */

/* Seconds since the shop opened, for the [t= n] timestamps */
int now(void)
{
    return (int)(time(NULL) - start_time);
}

/* Print the counter, e.g. "[ D2 ][ D4 ][ -- ]".
 * Call this only while holding counter_mutex, so the picture is consistent. */
void print_counter(void)
{
    for (int i = 0; i < COUNTER_SIZE; i++) {
        if (counter[i] == EMPTY_SPACE)
            printf("[ -- ]");
        else
            printf("[ D%-2d]", counter[i]);
    }
    printf("\n");
}

/* Take the counter: only one hand on the counter at a time (rule R3).
 * The NO_MUTEX demo switches this off.                                 */
void lock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_lock(&counter_mutex);
#endif
}

/* Hand the counter over to the next person */
void unlock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_unlock(&counter_mutex);
#endif
}

/* -------------------------- Barista thread ------------------------------ */
/* A barista makes DRINKS_PER_BARISTA drinks and puts each on the counter. */
void *barista(void *arg)
{
    int id = *(int *)arg;           /* barista number: 1 or 2 */

    for (int k = 0; k < DRINKS_PER_BARISTA; k++) {
        /* Barista 1 makes the odd drinks (1, 3, 5...), Barista 2 the even ones */
        int drink = id + NUM_BARISTAS * k;

        /* 1. Make the drink. No lock is held, so everyone else keeps working. */
        sleep(make_time[k]);

        /* 2. Wait for a FREE SPACE on the counter (rule R1).
         *    sem_trywait first, only so we can print that the barista waits. */
#ifndef NO_EMPTY
        if (sem_trywait(&empty) != 0) {
            printf("[t=%2d] Barista %d | counter FULL -> waits holding Drink %d\n",
                   now(), id, drink);
            sem_wait(&empty);       /* sleeps until a rider frees a space */
        }
#endif

        /* 3. CRITICAL SECTION: put the cup down (rule R3). */
        lock_counter();
        int space = in;                         /* the space I will use     */
        usleep(HAND_TIME_US);                   /* putting the cup down     */
        if (counter[space] != EMPTY_SPACE) {    /* should never happen      */
            if (drinks_on_counter >= COUNTER_SIZE) {
                overflow_drinks++;              /* no space left at all (R1) */
                printf("[t=%2d] Barista %d | !! counter already FULL: Drink %d lands ON TOP of Drink %d\n",
                       now(), id, drink, counter[space]);
            } else {
                covered_drinks++;               /* space still in use (R3)  */
                printf("[t=%2d] Barista %d | !! space still in use: Drink %d covers Drink %d\n",
                       now(), id, drink, counter[space]);
            }
        }
        counter[space] = drink;
        in = (space + 1) % COUNTER_SIZE;        /* next space, wraps 2 -> 0 */
        drinks_on_counter++;
        drinks_made++;
        if (drinks_on_counter > max_on_counter)
            max_on_counter = drinks_on_counter;
        printf("[t=%2d] Barista %d | puts Drink %-2d on counter  ", now(), id, drink);
        print_counter();
        unlock_counter();

        /* 4. Tell the riders a drink is READY: wakes one waiting rider. */
        sem_post(&full);
    }

    printf("[t=%2d] Barista %d | finished all %d drinks\n", now(), id, DRINKS_PER_BARISTA);
    return NULL;
}

/* --------------------------- Rider thread ------------------------------- */
/* A rider takes DRINKS_PER_RIDER drinks from the counter and delivers them. */
void *rider(void *arg)
{
    int id = *(int *)arg;           /* rider number: 1, 2 or 3 */

    for (int k = 0; k < DRINKS_PER_RIDER; k++) {
        /* 1. Wait for a DRINK on the counter (rule R2). */
#ifndef NO_FULL
        if (sem_trywait(&full) != 0) {
            printf("[t=%2d] Rider %d   | counter EMPTY -> waits for a drink\n",
                   now(), id);
            sem_wait(&full);        /* sleeps until a barista puts a drink down */
        }
#endif

        /* 2. CRITICAL SECTION: pick up the oldest cup (rule R3). */
        lock_counter();
        int space = out;                        /* the space I take from    */
        usleep(HAND_TIME_US);                   /* picking the cup up       */
        int drink = counter[space];
        counter[space] = EMPTY_SPACE;
        out = (space + 1) % COUNTER_SIZE;       /* next space, wraps 2 -> 0 */
        drinks_on_counter--;
        if (drink == EMPTY_SPACE) {
            phantom_pickups++;                  /* should never happen      */
            printf("[t=%2d] Rider %d   | !! takes NOTHING from an empty space ", now(), id);
        } else {
            times_delivered[drink]++;
            drinks_delivered++;
            printf("[t=%2d] Rider %d   | takes Drink %-2d             ", now(), id, drink);
        }
        print_counter();
        unlock_counter();

        /* 3. Tell the baristas a SPACE is free: wakes one waiting barista. */
        sem_post(&empty);

        /* 4. Deliver the drink to the customer. No lock is held. */
        sleep(deliver_time[id - 1]);
        if (drink != EMPTY_SPACE)
            printf("[t=%2d] Rider %d   | delivered Drink %d to the customer\n",
                   now(), id, drink);
    }

    printf("[t=%2d] Rider %d   | finished all %d deliveries\n", now(), id, DRINKS_PER_RIDER);
    return NULL;
}

/* ------------------------------- main ----------------------------------- */
int main(void)
{
    pthread_t barista_threads[NUM_BARISTAS];
    pthread_t rider_threads[NUM_RIDERS];
    int barista_ids[NUM_BARISTAS];  /* each thread gets its own id (never &i) */
    int rider_ids[NUM_RIDERS];

    setvbuf(stdout, NULL, _IOLBF, 0);   /* print each line immediately */

    /* Student IDs first, as required by the assignment brief */
    printf("%s\n", STUDENT_IDS);
    printf("CST306 Group Project - Bubble Tea Shop Pickup Counter\n");
#if defined(NO_EMPTY)
    printf("*** DEMO 1: sem_wait(&empty) removed - expect R1 to break ***\n");
#elif defined(NO_FULL)
    printf("*** DEMO 2: sem_wait(&full) removed - expect R2 to break ***\n");
#elif defined(NO_MUTEX)
    printf("*** DEMO 3: counter_mutex removed - expect R3 to break ***\n");
#endif
    printf("Baristas: %d | Riders: %d | Counter: %d cups | Drinks: %d\n",
           NUM_BARISTAS, NUM_RIDERS, COUNTER_SIZE, TOTAL_DRINKS);
    printf("=================================================================\n");

    /* 1. The counter starts with no cups on it */
    for (int i = 0; i < COUNTER_SIZE; i++)
        counter[i] = EMPTY_SPACE;

    /* 2. Create the semaphores and the mutex BEFORE any thread starts */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0 ||   /* all spaces free at opening */
        sem_init(&full, 0, 0) != 0) {               /* no drinks ready yet        */
        perror("sem_init");
        return EXIT_FAILURE;
    }
    pthread_mutex_init(&counter_mutex, NULL);       /* counter starts unlocked    */

    start_time = time(NULL);

    /* 3. Open the shop: start the baristas and the riders */
    for (int i = 0; i < NUM_BARISTAS; i++) {
        barista_ids[i] = i + 1;
        if (pthread_create(&barista_threads[i], NULL, barista, &barista_ids[i]) != 0) {
            perror("pthread_create");
            return EXIT_FAILURE;
        }
    }
    for (int i = 0; i < NUM_RIDERS; i++) {
        rider_ids[i] = i + 1;
        if (pthread_create(&rider_threads[i], NULL, rider, &rider_ids[i]) != 0) {
            perror("pthread_create");
            return EXIT_FAILURE;
        }
    }

    /* 4. Wait until everyone has finished */
    for (int i = 0; i < NUM_BARISTAS; i++)
        pthread_join(barista_threads[i], NULL);
    for (int i = 0; i < NUM_RIDERS; i++)
        pthread_join(rider_threads[i], NULL);

    /* 5. Check rule R4: every drink delivered exactly once */
    int lost = 0, twice = 0;
    for (int d = 1; d <= TOTAL_DRINKS; d++) {
        if (times_delivered[d] == 0) lost++;
        if (times_delivered[d] > 1)  twice++;
    }

    int r1_ok = (max_on_counter <= COUNTER_SIZE && overflow_drinks == 0);
    int r2_ok = (phantom_pickups == 0);
    int r3_ok = (covered_drinks == 0 && twice == 0);
    int r4_ok = (lost == 0 && twice == 0 && drinks_delivered == TOTAL_DRINKS);

    printf("=================================================================\n");
    printf("SUMMARY\n");
    printf("  Drinks made              : %d / %d\n", drinks_made, TOTAL_DRINKS);
    printf("  Drinks delivered         : %d / %d\n", drinks_delivered, TOTAL_DRINKS);
    printf("  Most drinks on counter   : %d (limit %d)\n", max_on_counter, COUNTER_SIZE);
    printf("  Put on a full counter    : %d\n", overflow_drinks);
    printf("  Put on a space in use    : %d\n", covered_drinks);
    printf("  Empty pickups (phantom)  : %d\n", phantom_pickups);
    printf("  Lost / delivered twice   : %d / %d\n", lost, twice);
    printf("  R1 counter never over 3  : %s\n", r1_ok ? "OK" : "BROKEN");
    printf("  R2 no empty pickups      : %s\n", r2_ok ? "OK" : "BROKEN");
    printf("  R3 one hand at a time    : %s\n", r3_ok ? "OK" : "BROKEN");
    printf("  R4 each drink once       : %s\n", r4_ok ? "OK" : "BROKEN");
    printf("  Result                   : %s\n",
           (r1_ok && r2_ok && r3_ok && r4_ok)
               ? "PASS - all synchronization rules held"
               : "FAIL - synchronization error detected");
    printf("=================================================================\n");

    /* 6. Close the shop: clean up */
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);
    return EXIT_SUCCESS;
}

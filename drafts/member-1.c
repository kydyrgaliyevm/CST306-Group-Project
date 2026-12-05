/*
 * CST306 Group Project - Semaphores with Mutex
 * Bubble Tea Shop: 2 baristas and 3 delivery riders share one pickup counter
 * (the producer-consumer / bounded-buffer problem).
 *
 * Build : gcc bubbletea.c -o bubbletea -pthread -Wall
 * Run   : ./bubbletea
 *
 * Failure demos for Section C (each removes ONE synchronization step):
 *   gcc bubbletea.c -o bubbletea_no_empty -pthread -Wall -DNO_EMPTY
 *   gcc bubbletea.c -o bubbletea_no_full  -pthread -Wall -DNO_FULL
 *   gcc bubbletea.c -o bubbletea_no_mutex -pthread -Wall -DNO_MUTEX
 */

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <time.h>
#include <pthread.h>
#include <semaphore.h>

/* ================= SHOP SETTINGS ================= */
#define NUM_BARISTAS        2   /* baristas making drinks (producer threads)        */
#define NUM_RIDERS          3   /* delivery riders (consumer threads)               */
#define COUNTER_SIZE        3   /* pickup counter holds at most 3 cups              */
#define DRINKS_PER_BARISTA  6   /* each barista makes 6 drinks  (2 x 6 = 12)        */
#define DRINKS_PER_RIDER    4   /* each rider delivers 4 drinks (3 x 4 = 12)        */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)
#define EMPTY_SPACE         0   /* value meaning "no cup in this counter space";
                                   drinks are numbered from 1, so 0 is never a drink */
#define HANDLING_TIME_US    100000  /* 0.1 s: a person's hand is on the counter while
                                       placing or picking up a cup                  */

/* ================= SHARED DATA =================
 * Every thread sees these same variables.
 * ALL of them may only be read or changed while holding counter_mutex. */

int counter[COUNTER_SIZE];      /* the pickup counter: drink number in each space,
                                   or EMPTY_SPACE; globals start at 0 = all empty   */
int in  = 0;                    /* next space a barista places a drink into         */
int out = 0;                    /* next space a rider takes a drink from            */
int next_drink_number = 1;      /* order number for the next drink made (1..12),
                                   so two baristas never use the same number        */

/* Statistics for the end-of-run summary */
int drinks_made       = 0;      /* total drinks placed on the counter               */
int drinks_delivered  = 0;      /* total real drinks taken by riders                */
int drinks_on_counter = 0;      /* cups on the counter right now                    */
int max_on_counter    = 0;      /* most cups ever on the counter at once (<= 3)     */
int clashes           = 0;      /* times a rule was broken (must stay 0)            */

time_t start_time;              /* when the shop opened, for the [t=..] timestamps  */

/* ================= SYNCHRONIZATION ================= */
sem_t empty;                    /* free spaces on the counter;  starts at COUNTER_SIZE (3) */
sem_t full;                     /* drinks waiting for pickup;   starts at 0                */
pthread_mutex_t counter_mutex;  /* "one hand on the counter at a time":
                                   protects every variable in SHARED DATA            */

/* ================= HELPERS ================= */

/* Seconds since the shop opened. */
int elapsed(void)
{
    return (int)(time(NULL) - start_time);
}

/* Prints the pickup counter, e.g.  [ D03 ][ --- ][ D12 ]
 * MUST be called while holding counter_mutex (it reads shared data). */
void print_counter(void)
{
    for (int i = 0; i < COUNTER_SIZE; i++)          /* every space: 0, 1, 2 */
    {
        if (counter[i] == EMPTY_SPACE)              /* no cup in this space */
            printf("[ --- ]");
        else                                        /* a cup: show its drink number */
            printf("[ D%02d ]", counter[i]);
    }
    printf("\n");
}

/* Prints one event line followed by the counter, e.g.
 * [t= 3] Barista 1 | puts Drink 04 on counter   [ D02 ][ D04 ][ --- ]
 * MUST be called while holding counter_mutex. */
void log_event(const char *role, int id, const char *action)
{
    printf("[t=%2d] %-7s %d | %-28s ", elapsed(), role, id, action);
    print_counter();
}

/* Take the "one hand on the counter" lock.
 * The NO_MUTEX demo removes it to show what goes wrong. */
void lock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_lock(&counter_mutex);
#endif
}

/* Release the "one hand on the counter" lock. */
void unlock_counter(void)
{
#ifndef NO_MUTEX
    pthread_mutex_unlock(&counter_mutex);
#endif
}

/* Barista waits until there is a free space on the counter (semaphore empty).
 * sem_trywait first, so the output shows when a barista really has to wait.
 * The NO_EMPTY demo removes this wait. */
void wait_for_free_space(int id)
{
#ifndef NO_EMPTY
    if (sem_trywait(&empty) != 0)                   /* counter is full right now */
    {
        printf("[t=%2d] Barista %d | counter FULL, waiting for a free space...\n",
               elapsed(), id);
        sem_wait(&empty);                           /* sleep until a rider frees a space */
    }
#else
    (void)id;                                       /* demo: barista never waits */
#endif
}

/* Rider waits until at least one drink is ready (semaphore full).
 * The NO_FULL demo removes this wait. */
void wait_for_drink(int id)
{
#ifndef NO_FULL
    if (sem_trywait(&full) != 0)                    /* counter is empty right now */
    {
        printf("[t=%2d] Rider   %d | counter EMPTY, waiting for a drink...\n",
               elapsed(), id);
        sem_wait(&full);                            /* sleep until a barista adds a drink */
    }
#else
    (void)id;                                       /* demo: rider never waits */
#endif
}

/* ================= BARISTA (producer) ================= */
/* Each barista makes DRINKS_PER_BARISTA drinks and places them on the counter. */
void *barista(void *arg)
{
    int id = *(int *)arg;                           /* this barista's number: 1 or 2 */
    char action[64];

    for (int i = 0; i < DRINKS_PER_BARISTA; i++)
    {
        sleep(id);                                  /* make the drink: barista 1 takes 1 s,
                                                       barista 2 takes 2 s; NO lock held   */

        wait_for_free_space(id);                    /* semaphore: wait for a free space   */

        lock_counter();                             /* mutex: only this barista touches
                                                       the counter now                    */
        int drink = next_drink_number++;            /* give the drink a unique number     */
        int space = in;                             /* the space this cup goes into       */
        usleep(HANDLING_TIME_US);                   /* placing the cup takes a moment     */

        if (counter[space] != EMPTY_SPACE)          /* a cup is already there: rule broken */
        {
            snprintf(action, sizeof(action), "!! knocks off Drink %02d", counter[space]);
            log_event("Barista", id, action);
            clashes++;
            drinks_on_counter--;                    /* that cup is lost */
        }

        counter[space] = drink;                     /* put the cup in the space           */
        in = (space + 1) % COUNTER_SIZE;            /* next space, wrapping 2 -> 0        */
        drinks_made++;
        drinks_on_counter++;
        if (drinks_on_counter > max_on_counter)     /* track the busiest moment           */
            max_on_counter = drinks_on_counter;

        snprintf(action, sizeof(action), "puts Drink %02d on counter", drink);
        log_event("Barista", id, action);
        unlock_counter();                           /* mutex: hand off the counter        */

        sem_post(&full);                            /* semaphore: one more drink is ready */
    }
    return NULL;
}

/* ================= RIDER (consumer) ================= */
/* Each rider picks up DRINKS_PER_RIDER drinks and delivers them. */
void *rider(void *arg)
{
    int id = *(int *)arg;                           /* this rider's number: 1, 2 or 3 */
    char action[64];

    for (int i = 0; i < DRINKS_PER_RIDER; i++)
    {
        wait_for_drink(id);                         /* semaphore: wait until a drink is ready */

        lock_counter();                             /* mutex: only this rider touches
                                                       the counter now                    */
        int space = out;                            /* the space to pick up from          */
        usleep(HANDLING_TIME_US);                   /* picking up the cup takes a moment  */
        int drink = counter[space];

        if (drink == EMPTY_SPACE)                   /* nothing there: rule broken         */
        {
            log_event("Rider  ", id, "!! grabs NOTHING (empty)");
            clashes++;
        }
        else
        {
            counter[space] = EMPTY_SPACE;           /* the space is free again            */
            drinks_delivered++;
            drinks_on_counter--;
            snprintf(action, sizeof(action), "takes Drink %02d", drink);
            log_event("Rider  ", id, action);
        }
        out = (space + 1) % COUNTER_SIZE;           /* next space, wrapping 2 -> 0        */
        unlock_counter();                           /* mutex: hand off the counter        */

        sem_post(&empty);                           /* semaphore: one more free space     */

        sleep(2 + id);                              /* deliver the drink (3 to 5 s);
                                                       NO lock held                       */
    }
    return NULL;
}

/* ================= SUMMARY ================= */
/* Called once at the end, after all threads have finished,
 * so no lock is needed: no other thread is running. */
void print_summary(void)
{
    int pass = drinks_made == TOTAL_DRINKS
            && drinks_delivered == TOTAL_DRINKS
            && max_on_counter <= COUNTER_SIZE
            && clashes == 0;

    printf("==============================================================\n");
    printf("SUMMARY\n");
    printf("  Drinks made          : %d (expected %d)\n", drinks_made, TOTAL_DRINKS);
    printf("  Drinks delivered     : %d (expected %d)\n", drinks_delivered, TOTAL_DRINKS);
    printf("  Max cups on counter  : %d (limit %d)\n", max_on_counter, COUNTER_SIZE);
    printf("  Rule violations      : %d\n", clashes);
    printf("  Result               : %s\n",
           pass ? "PASS - all synchronization rules held"
                : "FAIL - synchronization error detected");
    printf("==============================================================\n");
}

/* ================= MAIN ================= */
int main(void)
{
    pthread_t baristas[NUM_BARISTAS], riders[NUM_RIDERS];
    int barista_ids[NUM_BARISTAS], rider_ids[NUM_RIDERS];   /* one stable ID per thread */

    /* 1. Header: replace with the team's real student IDs */
    printf("CST306 Group Project - Bubble Tea Shop (Semaphores with Mutex)\n");
    printf("Team: [ID 1], [ID 2], [ID 3], [ID 4], [ID 5]\n");
    printf("Baristas: %d | Riders: %d | Counter: %d cups | Drinks: %d\n",
           NUM_BARISTAS, NUM_RIDERS, COUNTER_SIZE, TOTAL_DRINKS);
#if defined(NO_EMPTY)
    printf("*** DEMO BUILD: sem_wait(&empty) REMOVED ***\n");
#elif defined(NO_FULL)
    printf("*** DEMO BUILD: sem_wait(&full) REMOVED ***\n");
#elif defined(NO_MUTEX)
    printf("*** DEMO BUILD: counter_mutex REMOVED ***\n");
#endif
    printf("==============================================================\n");

    /* 2. Initialise synchronization: 3 free spaces, 0 drinks ready, mutex unlocked */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0 ||
        sem_init(&full, 0, 0) != 0 ||
        pthread_mutex_init(&counter_mutex, NULL) != 0)
    {
        perror("initialisation failed (sem_init does not work on macOS - use Linux)");
        return 1;
    }
    start_time = time(NULL);                        /* the shop opens now */

    /* 3. Start the baristas (producers) */
    for (int i = 0; i < NUM_BARISTAS; i++)
    {
        barista_ids[i] = i + 1;
        pthread_create(&baristas[i], NULL, barista, &barista_ids[i]);
    }

    /* 4. Start the riders (consumers) */
    for (int i = 0; i < NUM_RIDERS; i++)
    {
        rider_ids[i] = i + 1;
        pthread_create(&riders[i], NULL, rider, &rider_ids[i]);
    }

    /* 5. Wait for everyone to finish their shift */
    for (int i = 0; i < NUM_BARISTAS; i++)
        pthread_join(baristas[i], NULL);
    for (int i = 0; i < NUM_RIDERS; i++)
        pthread_join(riders[i], NULL);

    /* 6. Report the results */
    print_summary();

    /* 7. Clean up */
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);
    return 0;
}

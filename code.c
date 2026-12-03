/*
 * Course:      CST306 Principles of Operating Systems
 * Assessment:  Group Project - Mutex and Semaphore (CLO 2)
 * Scenario:    Bubble Tea Shop Pickup Counter (Producer-Consumer Problem)
 * Description: Simulates 2 baristas (producers) and 3 delivery riders (consumers)
 *              sharing a 3-cup pickup counter synchronized with 2 counting
 *              semaphores (empty, full) and 1 mutex lock (counter_mutex).
 *
 * Compile (Normal):  gcc bubbletea.c -o bubbletea -pthread -Wall
 * Compile (Demo 1):  gcc -DNO_EMPTY bubbletea.c -o demo1_no_empty -pthread -Wall
 * Compile (Demo 2):  gcc -DNO_FULL bubbletea.c -o demo2_no_full -pthread -Wall
 * Compile (Demo 3):  gcc -DNO_MUTEX bubbletea.c -o demo3_no_mutex -pthread -Wall
 */

#define _POSIX_C_SOURCE 200809L

#include <pthread.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

/* ============================================================================
 * SHOP CONFIGURATION CONSTANTS 
 * ============================================================================ */
#define NUM_BARISTAS        2   /* 2 baristas making bubble tea (producer threads) */
#define NUM_RIDERS          3   /* 3 GrabFood/foodpanda riders (consumer threads) */
#define COUNTER_SIZE        3   /* Pickup counter physically holds at most 3 cups */
#define DRINKS_PER_BARISTA  6   /* Each barista prepares 6 drinks (2 x 6 = 12) */
#define DRINKS_PER_RIDER    4   /* Each rider delivers 4 drinks (3 x 4 = 12) */
#define TOTAL_DRINKS        (NUM_BARISTAS * DRINKS_PER_BARISTA)
#define EMPTY_SLOT          0   /* Represents an unoccupied space on the counter */

/* Simulated preparation and delivery durations (in milliseconds) */
#define PREP_TIME_MIN_MS    300
#define PREP_TIME_RANGE_MS  300
#define DELIVERY_TIME_MS    750
#define RACE_WINDOW_MS      25  /* Preemption window used only in Demo 3 (-DNO_MUTEX) */

/* ============================================================================
 * SYNCHRONIZATION PRIMITIVES
 * ============================================================================ */
sem_t empty;                    /* Counting semaphore: free spaces on the pickup counter (starts at 3) */
sem_t full;                     /* Counting semaphore: finished drinks waiting for pickup (starts at 0) */
pthread_mutex_t counter_mutex;  /* Mutex lock: ensures only one hand touches the counter at a time */

/* ============================================================================
 * SHARED SHOP DATA (Protected by counter_mutex)
 * ============================================================================ */
int counter[COUNTER_SIZE];              /* Shared pickup counter array storing Drink IDs (or EMPTY_SLOT) */
int in = 0;                             /* Next circular counter slot where a barista puts a drink */
int out = 0;                            /* Next circular counter slot where a rider takes a drink */

int next_drink_id = 1;                  /* Sequential order ticket number (1 to 12) */
int drinks_made = 0;                    /* Total drinks placed onto the counter by baristas */
int drinks_delivered = 0;               /* Total drinks picked up from the counter by riders */
int drinks_on_counter = 0;              /* Current number of cups sitting on the counter */
int max_on_counter = 0;                 /* Highest number of cups observed on the counter at once */
int clash_count = 0;                    /* Count of rule violations (overflow, underflow, or slot clash) */
int delivered_tracker[TOTAL_DRINKS + 1];/* Tracks how many times each Drink ID (1..12) was delivered */

time_t shop_open_time;                  /* Timestamp when the shop simulation starts */

/*
 * Helper: pause_ms
 * Purpose: Suspends the calling thread for the given number of milliseconds to
 *          simulate real-world drink preparation or rider delivery travel time.
 */
void pause_ms(int milliseconds) {
    struct timespec req;
    req.tv_sec = milliseconds / 1000;
    req.tv_nsec = (long)(milliseconds % 1000) * 1000000L;
    nanosleep(&req, NULL);
}

/*
 * Helper: print_counter_state
 * Purpose: Prints the current contents of all 3 pickup counter slots in the
 *          format [ D1 ][ -- ][ D4 ]. Must be called while holding counter_mutex
 *          so the displayed counter snapshot is consistent.
 */
void print_counter_state(void) {
    for (int i = 0; i < COUNTER_SIZE; i++) {
        if (counter[i] == EMPTY_SLOT) {
            printf("[ -- ]");
        } else {
            printf("[ D%-2d]", counter[i]);
        }
    }
    printf("\n");
    fflush(stdout);
}

/*
 * Thread Function: barista (Producer)
 * Purpose: Simulates one barista preparing DRINKS_PER_BARISTA (6) bubble tea
 *          orders and placing each finished drink onto the shared counter.
 */
void *barista(void *arg) {
    int barista_id = *(int *)arg;

    for (int i = 0; i < DRINKS_PER_BARISTA; i++) {
        /* Step 1: Prepare the bubble tea order at the workstation (outside lock) */
        int prep_ms = PREP_TIME_MIN_MS + (rand() % PREP_TIME_RANGE_MS);
        pause_ms(prep_ms);

        /* Step 2: Wait for a free space on the pickup counter (Enforces Rule R1)
         * Key rule: sem_wait MUST happen BEFORE locking counter_mutex to avoid deadlock. */
#ifndef NO_EMPTY
        sem_wait(&empty);
#endif

        /* Step 3: Acquire exclusive access to the pickup counter (Enforces Rule R3) */
#ifndef NO_MUTEX
        pthread_mutex_lock(&counter_mutex);
#endif

        /* --- CRITICAL SECTION: Placing drink onto the shared counter --- */
        int slot = in;
        int drink_id = next_drink_id++;

#ifdef NO_MUTEX
        /* Simulate a thread context switch mid-placement so Demo 3 reliably
         * exposes two baristas grabbing the same counter slot without a mutex. */
        pause_ms(RACE_WINDOW_MS);
#endif

        /* Check if the target slot is already occupied (detects R1 overflow or R3 slot clash) */
        if (counter[slot] != EMPTY_SLOT) {
            clash_count++;
            int elapsed = (int)difftime(time(NULL), shop_open_time);
            printf("[t=%2d] Barista %d | puts Drink %-2d on counter ",
                   elapsed, barista_id, drink_id);
            counter[slot] = drink_id;
            in = (slot + 1) % COUNTER_SIZE;
            drinks_made++;
            print_counter_state();
            printf("       >>> VIOLATION: Slot %d already held a drink (overwritten)!\n", slot);
        } else {
            counter[slot] = drink_id;
            in = (slot + 1) % COUNTER_SIZE;
            drinks_made++;
            drinks_on_counter++;

            if (drinks_on_counter > max_on_counter) {
                max_on_counter = drinks_on_counter;
            }

            int elapsed = (int)difftime(time(NULL), shop_open_time);
            printf("[t=%2d] Barista %d | puts Drink %-2d on counter ",
                   elapsed, barista_id, drink_id);
            print_counter_state();
        }
        /* --- END CRITICAL SECTION --- */

        /* Step 4: Release exclusive access to the pickup counter */
#ifndef NO_MUTEX
        pthread_mutex_unlock(&counter_mutex);
#endif

        /* Step 5: Signal waiting riders that a new drink is ready for pickup
         * Key rule: sem_post happens AFTER unlocking counter_mutex. */
        sem_post(&full);
    }

    return NULL;
}

/*
 * Thread Function: rider (Consumer)
 * Purpose: Simulates one delivery rider picking up DRINKS_PER_RIDER (4) drinks
 *          from the shared counter and delivering them to customers.
 */
void *rider(void *arg) {
    int rider_id = *(int *)arg;

    for (int i = 0; i < DRINKS_PER_RIDER; i++) {
        /* Step 1: Wait until at least one drink is ready on the counter (Enforces Rule R2)
         * Key rule: sem_wait MUST happen BEFORE locking counter_mutex to avoid deadlock. */
#ifndef NO_FULL
        sem_wait(&full);
#endif

        /* Step 2: Acquire exclusive access to the pickup counter (Enforces Rule R3) */
#ifndef NO_MUTEX
        pthread_mutex_lock(&counter_mutex);
#endif

        /* --- CRITICAL SECTION: Taking drink off the shared counter --- */
        int slot = out;
        int taken_drink = counter[slot];

#ifdef NO_MUTEX
        /* Simulate a thread context switch mid-pickup so Demo 3 reliably
         * exposes two riders taking from the same slot without a mutex. */
        pause_ms(RACE_WINDOW_MS);
#endif

        if (taken_drink == EMPTY_SLOT) {
            /* Rider reached into an empty counter slot (violates Rule R2 or R3) */
            clash_count++;
            out = (slot + 1) % COUNTER_SIZE;
            int elapsed = (int)difftime(time(NULL), shop_open_time);
            printf("[t=%2d] Rider %d   | takes Drink 0 (EMPTY!)     ", elapsed, rider_id);
            print_counter_state();
            printf("       >>> VIOLATION: Rider %d tried to take from empty slot %d!\n",
                   rider_id, slot);
        } else {
            counter[slot] = EMPTY_SLOT;
            out = (slot + 1) % COUNTER_SIZE;
            drinks_delivered++;
            drinks_on_counter--;

            if (taken_drink >= 1 && taken_drink <= TOTAL_DRINKS) {
                delivered_tracker[taken_drink]++;
                if (delivered_tracker[taken_drink] > 1) {
                    clash_count++;
                    printf("       >>> VIOLATION: Drink %d was picked up more than once!\n",
                           taken_drink);
                }
            }

            int elapsed = (int)difftime(time(NULL), shop_open_time);
            printf("[t=%2d] Rider %d   | takes Drink %-2d            ",
                   elapsed, rider_id, taken_drink);
            print_counter_state();
        }
        /* --- END CRITICAL SECTION --- */

        /* Step 3: Release exclusive access to the pickup counter */
#ifndef NO_MUTEX
        pthread_mutex_unlock(&counter_mutex);
#endif

        /* Step 4: Signal baristas that a counter space is now free
         * Key rule: sem_post happens AFTER unlocking counter_mutex. */
        sem_post(&empty);

        /* Step 5: Deliver the drink to the customer (outside lock) */
        pause_ms(DELIVERY_TIME_MS);
    }

    return NULL;
}

/*
 * Helper: print_summary
 * Purpose: Evaluates rules R1 through R4 at the end of the shift and prints
 *          whether the simulation achieved PASS or FAIL.
 */
void print_summary(void) {
    bool all_delivered_once = true;
    for (int d = 1; d <= TOTAL_DRINKS; d++) {
        if (delivered_tracker[d] != 1) {
            all_delivered_once = false;
            break;
        }
    }

    bool rule_r1_ok = (max_on_counter <= COUNTER_SIZE);
    bool rule_r2_ok = (drinks_on_counter >= 0);
    bool rule_r3_ok = (clash_count == 0);
    bool rule_r4_ok = (drinks_made == TOTAL_DRINKS) &&
                      (drinks_delivered == TOTAL_DRINKS) &&
                      all_delivered_once;

    printf("\n====================================================================\n");
    printf("END-OF-SHIFT SUMMARY\n");
    printf("====================================================================\n");
    printf("Drinks made      : %d / %d\n", drinks_made, TOTAL_DRINKS);
    printf("Drinks delivered : %d / %d\n", drinks_delivered, TOTAL_DRINKS);
    printf("Max on counter   : %d (limit <= %d)\n", max_on_counter, COUNTER_SIZE);
    printf("Clashes / errors : %d\n", clash_count);

    if (rule_r1_ok && rule_r2_ok && rule_r3_ok && rule_r4_ok) {
        printf("Status           : PASS (All rules R1-R4 satisfied)\n");
    } else {
        printf("Status           : FAIL\n");
        if (!rule_r1_ok || clash_count > 0) {
            printf("  - Check R1/R3: Counter overflow or slot collision occurred.\n");
        }
        if (!rule_r2_ok || clash_count > 0) {
            printf("  - Check R2/R3: Rider accessed empty slot or duplicate pickup.\n");
        }
        if (!rule_r4_ok) {
            printf("  - Broken R4: Not all 12 drinks were made and delivered once.\n");
        }
    }
    printf("====================================================================\n");
}

/*
 * Main Function
 * Purpose: Prints team member IDs, initializes the counter, semaphores, and
 *          mutex, spawns all 5 worker threads, waits for completion, prints
 *          the final summary, and cleans up OS resources.
 */
int main(void) {
    pthread_t barista_threads[NUM_BARISTAS];
    pthread_t rider_threads[NUM_RIDERS];
    int barista_ids[NUM_BARISTAS];
    int rider_ids[NUM_RIDERS];

    /* Display all group member student IDs at the very beginning of output */
    printf("AIT2504567, AIT2502011, AIT2504353, AIT2504354, AIT2504355\n");
    printf("CST306 Group Project - Bubble Tea Shop Pickup Counter Simulation\n");

#ifdef NO_EMPTY
    printf("[MODE: DEMO 1 - sem_wait(&empty) REMOVED (Expect R1 Overflow FAIL)]\n");
#elif defined(NO_FULL)
    printf("[MODE: DEMO 2 - sem_wait(&full) REMOVED (Expect R2 Underflow FAIL)]\n");
#elif defined(NO_MUTEX)
    printf("[MODE: DEMO 3 - counter_mutex REMOVED (Expect R3 Race Clash FAIL)]\n");
#else
    printf("[MODE: NORMAL - Full Synchronization Enabled (Expect PASS)]\n");
#endif
    printf("--------------------------------------------------------------------\n");

    srand((unsigned int)time(NULL));
    shop_open_time = time(NULL);

    /* Initialize all pickup counter slots to empty */
    for (int i = 0; i < COUNTER_SIZE; i++) {
        counter[i] = EMPTY_SLOT;
    }

    /* Initialize per-drink delivery verification tracker */
    for (int d = 0; d <= TOTAL_DRINKS; d++) {
        delivered_tracker[d] = 0;
    }

    /* Initialize counting semaphores:
     * empty = COUNTER_SIZE (3 free spaces available initially)
     * full  = 0 (0 drinks ready on the counter initially) */
    if (sem_init(&empty, 0, COUNTER_SIZE) != 0) {
        perror("Failed to initialize empty semaphore");
        return EXIT_FAILURE;
    }
    if (sem_init(&full, 0, 0) != 0) {
        perror("Failed to initialize full semaphore");
        return EXIT_FAILURE;
    }

    /* Initialize mutex lock for exclusive counter access */
    if (pthread_mutex_init(&counter_mutex, NULL) != 0) {
        perror("Failed to initialize counter_mutex");
        return EXIT_FAILURE;
    }

    /* Start 2 barista (producer) threads */
    for (int i = 0; i < NUM_BARISTAS; i++) {
        barista_ids[i] = i + 1;
        if (pthread_create(&barista_threads[i], NULL, barista, &barista_ids[i]) != 0) {
            perror("Failed to create barista thread");
            return EXIT_FAILURE;
        }
    }

    /* Start 3 delivery rider (consumer) threads */
    for (int i = 0; i < NUM_RIDERS; i++) {
        rider_ids[i] = i + 1;
        if (pthread_create(&rider_threads[i], NULL, rider, &rider_ids[i]) != 0) {
            perror("Failed to create rider thread");
            return EXIT_FAILURE;
        }
    }

    /* Wait for all baristas and riders to finish their shift */
    for (int i = 0; i < NUM_BARISTAS; i++) {
        pthread_join(barista_threads[i], NULL);
    }
    for (int i = 0; i < NUM_RIDERS; i++) {
        pthread_join(rider_threads[i], NULL);
    }

    /* Print end-of-shift verification report */
    print_summary();

    /* Clean up synchronization primitives */
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);

    return EXIT_SUCCESS;
}
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>

// ==========================================
// 1. CONSTANTS
// ==========================================

#define NUM_BARISTAS 2
#define NUM_RIDERS 3
#define COUNTER_SIZE 3

#define DRINKS_PER_BARISTA 6
#define DRINKS_PER_RIDER 4

#define TOTAL_DRINKS (NUM_BARISTAS * DRINKS_PER_BARISTA)

// ==========================================
// 2. SHARED VARIABLES
// ==========================================

// -1 represents an empty counter position.
int counter[COUNTER_SIZE];

// Circular buffer indexes.
int in = 0;
int out = 0;

// Current number of drinks on the counter.
int occupancy = 0;

// Unique drink identification number.
int next_drink_id = 1;

// Statistics.
int drinks_made = 0;
int drinks_delivered = 0;
int max_occupancy = 0;
int clashes = 0;
int event_number = 0;

// Semaphores.
sem_t empty;
sem_t full;

// Mutex.
pthread_mutex_t counter_mutex;

// ==========================================
// 3. DISPLAY COUNTER FUNCTION
// ==========================================

void display_counter(void)
{
    for (int i = 0; i < COUNTER_SIZE; i++)
    {
        if (counter[i] == -1)
        {
            printf("[ -- ]");
        }
        else
        {
            printf("[ D%d ]", counter[i]);
        }
    }
}

// ==========================================
// 4. BARISTA FUNCTION (PRODUCER)
// ==========================================

void *barista(void *arg)
{
    int id = *(int *)arg;

    for (int i = 0; i < DRINKS_PER_BARISTA; i++)
    {
        // Simulate preparing a drink.
        sleep(1);

        // Wait for an available counter space.
        sem_wait(&empty);

        // Lock the counter to prevent simultaneous access.
        pthread_mutex_lock(&counter_mutex);

        // Check counter capacity.
        if (occupancy >= COUNTER_SIZE)
        {
            clashes++;
        }

        // Generate a unique drink ID.
        int drink_id = next_drink_id++;

        // Place the drink on the counter.
        counter[in] = drink_id;

        // Move to the next counter position.
        in = (in + 1) % COUNTER_SIZE;

        // Update statistics.
        occupancy++;
        drinks_made++;

        if (occupancy > max_occupancy)
        {
            max_occupancy = occupancy;
        }

        // Display production event.
        event_number++;

        printf("[t=%2d] Barista %d | puts Drink %d on counter ",
               event_number, id, drink_id);

        display_counter();
        printf("\n");

        // Unlock the counter.
        pthread_mutex_unlock(&counter_mutex);

        // Inform riders that a drink is available.
        sem_post(&full);
    }

    return NULL;
}

// ==========================================
// 5. RIDER FUNCTION (CONSUMER)
// ==========================================

void *rider(void *arg)
{
    int id = *(int *)arg;

    for (int i = 0; i < DRINKS_PER_RIDER; i++)
    {
        // Wait until a drink is available.
        sem_wait(&full);

        // Lock the counter to prevent simultaneous access.
        pthread_mutex_lock(&counter_mutex);

        // Check whether a drink is available.
        if (occupancy <= 0 || counter[out] == -1)
        {
            clashes++;
        }

        // Take the drink from the counter.
        int drink_id = counter[out];

        // Mark the position as empty.
        counter[out] = -1;

        // Move to the next counter position.
        out = (out + 1) % COUNTER_SIZE;

        // Update statistics.
        occupancy--;
        drinks_delivered++;

        // Display collection event.
        event_number++;

        printf("[t=%2d] Rider %d | takes Drink %d ",
               event_number, id, drink_id);

        display_counter();
        printf("\n");

        // Unlock the counter.
        pthread_mutex_unlock(&counter_mutex);

        // Inform baristas that a space is available.
        sem_post(&empty);

        // Simulate delivering the drink.
        sleep(1);
    }

    return NULL;
}

// ==========================================
// 6. MAIN FUNCTION
// ==========================================

int main(void)
{
    pthread_t barista_threads[NUM_BARISTAS];
    pthread_t rider_threads[NUM_RIDERS];

    int barista_ids[NUM_BARISTAS];
    int rider_ids[NUM_RIDERS];

    // Display project information.
    printf("====================================\n");
    printf("       BUBBLE TEA SHOP SYSTEM\n");
    printf("====================================\n");

    printf("Group Member 1: [Student ID]\n");
    printf("Group Member 2: [Student ID]\n");
    printf("Group Member 3: [Student ID]\n");
    printf("Group Member 4: [Student ID]\n");
    printf("Group Member 5: [Student ID]\n");

    printf("\nStarting bubble tea shop...\n\n");

    // Initialise all counter positions as empty.
    for (int i = 0; i < COUNTER_SIZE; i++)
    {
        counter[i] = -1;
    }

    // Initialise empty semaphore.
    // Initially, all three counter spaces are available.
    sem_init(&empty, 0, COUNTER_SIZE);

    // Initialise full semaphore.
    // Initially, there are no drinks available.
    sem_init(&full, 0, 0);

    // Initialise mutex.
    pthread_mutex_init(&counter_mutex, NULL);

    // Create two barista threads.
    for (int i = 0; i < NUM_BARISTAS; i++)
    {
        barista_ids[i] = i + 1;

        pthread_create(
            &barista_threads[i],
            NULL,
            barista,
            &barista_ids[i]
        );
    }

    // Create three rider threads.
    for (int i = 0; i < NUM_RIDERS; i++)
    {
        rider_ids[i] = i + 1;

        pthread_create(
            &rider_threads[i],
            NULL,
            rider,
            &rider_ids[i]
        );
    }

    // Wait for all baristas to finish.
    for (int i = 0; i < NUM_BARISTAS; i++)
    {
        pthread_join(barista_threads[i], NULL);
    }

    // Wait for all riders to finish.
    for (int i = 0; i < NUM_RIDERS; i++)
    {
        pthread_join(rider_threads[i], NULL);
    }

    // ======================================
    // 7. FINAL SUMMARY
    // ======================================

    printf("\n");
    printf("====================================\n");
    printf("          FINAL SUMMARY\n");
    printf("====================================\n");

    printf("Drinks made       : %d / %d\n",
           drinks_made, TOTAL_DRINKS);

    printf("Drinks delivered  : %d / %d\n",
           drinks_delivered, TOTAL_DRINKS);

    printf("Maximum occupancy : %d / %d\n",
           max_occupancy, COUNTER_SIZE);

    printf("Clashes detected  : %d\n", clashes);

    // Check all synchronization requirements.
    if (drinks_made == TOTAL_DRINKS &&
        drinks_delivered == TOTAL_DRINKS &&
        occupancy == 0 &&
        max_occupancy <= COUNTER_SIZE &&
        clashes == 0)
    {
        printf("\nRESULT: PASS\n");
    }
    else
    {
        printf("\nRESULT: FAIL\n");
    }

    // Destroy synchronization resources.
    sem_destroy(&empty);
    sem_destroy(&full);
    pthread_mutex_destroy(&counter_mutex);

    return 0;
}
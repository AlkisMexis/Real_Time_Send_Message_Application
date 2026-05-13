#define _GNU_SOURCE // Ενεργοποίηση επεκτάσεων του GNU (π.χ. sched_setattr() ). Μπαίνει πάντοτε πριν από οποιοδήποτε #include και είναι απαραίτητη για την χρήση της SCHED_DEADLINE
#include <stdio.h>
#include <stdlib.h> // Βιβλιοθήκη για τις συναρτήσεις μνήμης. Στην περίπτωσή μας επιτρέψουν την χρήση της rand() και της qsort()
#include <stdint.h> // Ορίζει τύπους δεδομένων σταθερού μεγέθους: uint32_t, uint64_t
#include <pthread.h> //  Υποστήριξη για POSIX νημάτων (threads): pthread_create(), pthread_join(), pthread_attr_*().
#include <string.h> // Παρέχει συναρτήσεις για επεξεργασία συμβολοσειρών (strcpy, strcmp, strlen, snprintf).
#include <unistd.h> // Δηλώνει βασικές κλήσεις συστήματος: fork(), sleep(), getpid(), getppid(), sysconf().
#include <signal.h> //Δήλωση συναρτήσεων διαχείρισης σημάτων (π.χ. signal(), kill()) 
#include <time.h>  // Χάρη σε αυτήν θα μπορώ να χρησιμοποίησω τις συναρτήσεις time(), strftime(), localtime() για μορφοποίηση ώρας.
#include <sched.h> // Επιτρέπει την χρήση των POSIX πολιτικών χρονοπρογραμματισμού: sched_setscheduler(), sched_getscheduler(), sched_yield().
#include <sys/syscall.h> //Επιτρέπει την δυνατότητα χρήσης κλήσεις συστήματος απευθείας μέσω syscall().
#include <errno.h> // Βιβλιοθήκη  διαχείρισης σφαλμάτων από system/library calls.

#define MSG_TEXT_LEN 256
#define TYPE_TEXT 1
#define TYPE_IMAGE 2
#define MAX_CONVERSATIONS 15
#define MAX_MSG_PER_CONV 100

// Μέγιστος αριθμός μηνυμάτων και διάρκεια εκτέλεσης, μεταβλητές που τροποποιούνται από το χρήστη
int MAX_MSG = 500;
int RUN_DURATION = 240;

// Δομή μηνύματος με αποστολέα, τύπο (κείμενο ή εικόνα), περιεχόμενο, μέγεθος και χρονική σήμανση
typedef struct {
    char sender[32];
    int type; // text or image
    char content[MSG_TEXT_LEN];
    size_t size;
    struct timespec timestamp;
} Message;

// Δομή συνομιλίας ανά συμμετέχοντα, αποθηκεύει πίνακα μηνυμάτων και πλήθος αυτών
typedef struct {
    char participant[32];
    Message messages[MAX_MSG_PER_CONV];
    int msg_count;
} Conversation;

// Πίνακας συνομιλιών και πλήθος συνομιλιών
Conversation conversations[MAX_CONVERSATIONS];
int conv_count = 0;

// Ουρά μηνυμάτων και πλήθος μηνυμάτων
Message message_queue[500];
int msg_count = 0;
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;

// Προσθήκη μηνύματος στη σωστή συνομιλία βάσει αποστολέα
void add_to_conversation(Message *msg) {
    for (int i = 0; i < conv_count; i++) {
        if (strcmp(conversations[i].participant, msg->sender) == 0) {
            conversations[i].messages[conversations[i].msg_count++] = *msg;
            return;
        }
    }
    // Δημιουργία νέας συνομιλίας αν δεν υπάρχει ήδη
    if (conv_count < MAX_CONVERSATIONS) {
        strcpy(conversations[conv_count].participant, msg->sender);
        conversations[conv_count].messages[0] = *msg;
        conversations[conv_count].msg_count = 1;
        conv_count++;
    }
}

// Νήμα που δημιουργεί τυχαία μηνύματα ανά τακτά χρονικά διαστήματα
void* generate_messages(void *arg) {
    srand(time(NULL));
    while (msg_count < MAX_MSG) {
        sleep(rand() % 3 + 1);  // αναμονή 1-3 δευτερόλεπτα
        pthread_mutex_lock(&queue_mutex);
        if (msg_count < MAX_MSG) {
            Message *m = &message_queue[msg_count++];
            clock_gettime(CLOCK_REALTIME, &m->timestamp);  // αποθήκευση timestamp
            m->type = rand() % 2 ? TYPE_TEXT : TYPE_IMAGE;
            snprintf(m->sender, 32, "User%d", rand() % MAX_CONVERSATIONS);
            snprintf(m->content, MSG_TEXT_LEN, m->type == TYPE_TEXT ? "Hello from %s" : "[Image]", m->sender);
            m->size = strlen(m->content);
            printf(" Νέο μήνυμα από %s\n", m->sender);
        }
        pthread_mutex_unlock(&queue_mutex);
    }
    return NULL;
}

// Νήμα για μετάδοση κειμενικού μηνύματος με προτεραιότητα SCHED_RR
void* transfer_text_message(void* arg) {
    Message* msg = (Message*)arg;
    struct sched_param param = { .sched_priority = 49 };
    pthread_setschedparam(pthread_self(), SCHED_RR, &param);
    printf("Transferring TEXT from %s: %.20s\n", msg->sender, msg->content);
    add_to_conversation(msg);
    return NULL;
}

// Νήμα για μετάδοση εικόνας με προτεραιότητα SCHED_FIFO και τεχνητή καθυστέρηση
void* transfer_image_message(void* arg) {
    Message* msg = (Message*)arg;
    struct sched_param param = { .sched_priority = 48 };
    pthread_setschedparam(pthread_self(), SCHED_FIFO, &param);
    int delay = rand() % 2 + 1;
    sleep(delay);  // καθυστέρηση για προσομοίωση μεταφοράς εικόνας
    printf("Transferring IMAGE from %s (delay %d sec)\n", msg->sender, delay);
    add_to_conversation(msg);
    return NULL;
}

// Νήμα ελέγχου που εκτελείται περιοδικά και μεταφέρει όλα τα μηνύματα από την ουρά
void* periodic_check(void* arg) {
    // Δέσμευση σε συγκεκριμένο πυρήνα CPU
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(1, &cpuset);
    sched_setaffinity(0, sizeof(cpu_set_t), &cpuset);

    // Ρύθμιση χρονοπρογραμματισμού SCHED_DEADLINE
    struct sched_attr {
        uint32_t size;
        uint32_t sched_policy;
        uint64_t sched_flags;
        int32_t sched_nice;
        uint32_t sched_priority;
        uint64_t sched_runtime;
        uint64_t sched_deadline;
        uint64_t sched_period;
    } attr = {
        .size = sizeof(struct sched_attr),
        .sched_policy = SCHED_DEADLINE,
        .sched_runtime = 10 * 1000 * 1000,       // 10ms
        .sched_deadline = 50 * 1000 * 1000,      // 50ms
        .sched_period = 2 * 1000 * 1000 * 1000   // 2s
    };
    syscall(SYS_sched_setattr, 0, &attr, 0);

    // Περιοδικός έλεγχος και δημιουργία νημάτων μεταφοράς για κάθε μήνυμα
    while (1) {
        sleep(2);
        pthread_mutex_lock(&queue_mutex);
        for (int i = 0; i < msg_count; i++) {
            pthread_t tid;
            if (message_queue[i].type == TYPE_TEXT) {
                pthread_create(&tid, NULL, transfer_text_message, &message_queue[i]);
            } else {
                pthread_create(&tid, NULL, transfer_image_message, &message_queue[i]);
            }
        }
        msg_count = 0;  // εκκαθάριση ουράς
        pthread_mutex_unlock(&queue_mutex);
    }
    return NULL;
}

// Νήμα που εμφανίζει τις συνομιλίες μετά από αναμονή
void* display_conversations(void* arg) {
    sleep(5);  // αρχική αναμονή για συγκέντρωση μηνυμάτων
    for (int i = 0; i < conv_count; i++) {
        printf("\n Συζήτηση με %s:\n", conversations[i].participant);
        for (int j = conversations[i].msg_count - 1; j >= 0; j--) {
            Message *m = &conversations[i].messages[j];
            printf("• [%ld] %s: %.20s %s\n",
                   m->timestamp.tv_sec,
                   m->sender,
                   m->content,
                   m->type == TYPE_IMAGE ? "(εικόνα)" : "");
        }
    }
    return NULL;
}

// Συνάρτηση main που διαβάζει τα ορίσματα του χρήστη (τα οποία είναι ο Αριθμός μηνυμάτων και η διάρκεια εκτέλεσης της εφαρμογής σε δευτερόλεπτα) και εκκινεί τα νήματα
int main(int argc, char *argv[]) {
    if (argc != 3) {
        fprintf(stderr, "Χρήση: %s <Αριθμός μηνυμάτων> <Χρονική διάρκεια σε δευτερόλεπτα>\n", argv[0]);
        exit(EXIT_FAILURE);
    }

    MAX_MSG = atoi(argv[1]);
    if (MAX_MSG > 500) MAX_MSG = 500;
    RUN_DURATION = atoi(argv[2]);

    pthread_t generator, checker, viewer;
    pthread_create(&generator, NULL, generate_messages, NULL);
    pthread_create(&checker, NULL, periodic_check, NULL);
    pthread_create(&viewer, NULL, display_conversations, NULL);

    sleep(RUN_DURATION);  // διάρκεια εκτέλεσης εφαρμογής
    return 0;
}

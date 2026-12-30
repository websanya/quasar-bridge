// Apache-2.0. Adapted from skrashevich/quasar-bridge PR 120.
// Modified for the station firmware, bounded lifetime and offline model check.
/* Firmware command-spotter ABI documented in Morvex885/pulsar, docs/hardware.md. */
#include <dlfcn.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define LIBS "/system/vendor/quasar/libs/"
#if defined(STATION_PLUM)
#define SPOTTER_LIB LIBS "libyandex_evil.so"
#else
#define SPOTTER_LIB LIBS "libyandex_spotter.so"
#endif
#define COMMAND_MODEL "/system/vendor/quasar/spotter_models/command"
#include <sys/resource.h>
#include <sys/prctl.h>
#include <signal.h>
#include <stdlib.h>

// Pin the firmware ABI. Plum uses an armhf userspace on an arm64 kernel.
#if defined(STATION_PLUM) && !defined(__ARM_PCS_VFP)
#error "Plum requires an armhf toolchain"
#endif
#if (defined(__aarch64__) || defined(__arm__)) && defined(__GLIBC__)
#ifdef __arm__
#define FW_GLIBC "GLIBC_2.4"
extern int fw_prctl(int, ...);
__asm__(".symver fw_prctl,prctl@" FW_GLIBC);
#undef prctl
#define prctl fw_prctl
#else
#define FW_GLIBC "GLIBC_2.17"
#endif
extern void *open217(const char *, int);
extern void *symbol217(void *, const char *);
__asm__(".symver open217,dlopen@" FW_GLIBC);
__asm__(".symver symbol217,dlsym@" FW_GLIBC);
#define dlopen open217
#define dlsym symbol217
typedef int (*app_main)(int,char **,char **);
typedef void (*hook)(void);
extern int start217(app_main,int,char **,hook,hook,hook,void *);
__asm__(".symver start217,__libc_start_main@" FW_GLIBC);
int __wrap___libc_start_main(app_main m,int n,char **v,hook i,hook f,hook rt,void *sp) {
    return start217(m,n,v,i,f,rt,sp);
}
#endif

int main(int argc, char **argv) {
    bool check = argc == 2 && !strcmp(argv[1], "--check-model");
    if (argc != 1 && !check) return 2;
    struct rlimit zero = {0, 0};
    if (setrlimit(RLIMIT_CORE, &zero) || prctl(PR_SET_DUMPABLE, 0) ||
        prctl(PR_SET_PDEATHSIG, SIGKILL) || getppid() == 1) return 3;
    alarm(check ? 5 : 90);
    void *lib = dlopen(SPOTTER_LIB, RTLD_NOW | RTLD_LOCAL);
    if (!lib) return 4;

    void *(*read_config)(const char *, void **) = dlsym(lib, "spotter_conf_read");
    long (*channel_count)(void *, long, void **) = dlsym(lib, "spotter_conf_get_required_channel_count");
    void *(*create)(void *, int, int, const int *, bool, void **) = dlsym(lib, "spotter_create_multichannel");
    void (*submit)(void *, const void *, size_t, void **) = dlsym(lib, "spotter_submit_raw_data");
    int (*next)(void *, void **) = dlsym(lib, "spotter_get_next_event");
    const char *(*phrase)(void *, void **) = dlsym(lib, "spotter_get_current_phrase");
    if (!read_config || !channel_count || !create || !submit || !next || !phrase) {
        fputs("The firmware spotter ABI is incomplete.\n", stderr);
        return 1;
    }

    void *error = NULL;
    const char *model = COMMAND_MODEL;
    void *config = read_config(model, &error);
    if (!config || error) {
        fputs("Cannot load the firmware command model.\n", stderr);
        return 1;
    }
    for (long channel = 0; channel < 6; channel++) {
        if (channel_count(config, channel, &error) != (channel == 0 ? 1 : 0) || error) {
            fputs("The firmware command model does not accept a single omni channel.\n", stderr);
            return 1;
        }
    }
    const int omni = 0;
    void *spotter = create(config, 16000, 1, &omni, false, &error);
    if (!spotter || error) {
        fputs("Cannot initialize the firmware command spotter.\n", stderr);
        return 1;
    }

    if (check) return 0;
    int16_t pcm[320];
    size_t samples;
    while ((samples = fread(pcm, sizeof(pcm[0]), 320, stdin)) != 0) {
        /* Midi's echo-cancelled loopback is quiet (a few dozen PCM counts). */
        int peak = 1;
        for (size_t i = 0; i < samples; i++) {
            int magnitude = pcm[i] < 0 ? -(int)pcm[i] : pcm[i];
            if (magnitude > peak) peak = magnitude;
        }
        int gain = INT16_MAX / peak;
        if (gain > 16) gain = 16;
        if (gain > 1) {
            for (size_t i = 0; i < samples; i++) pcm[i] *= gain;
        }
        submit(spotter, pcm, samples * sizeof(pcm[0]), &error);
        if (error) return 1;
        for (int i = 0; i < 16; i++) {
            int event = next(spotter, &error);
            if (error) return 1;
            if (event <= 0 || event > 9 || event == 4 || event == 7 || event == 9) break;
            if (event != 2 && event != 5) continue;
            const char *word = phrase(spotter, &error);
            if (error) return 1;
            if (word && (!strcmp(word, "стоп") || !strcmp(word, "хватит"))) {
                puts("stop");
                return 0;
            }
        }
    }
    return ferror(stdin) ? 1 : 0;
}

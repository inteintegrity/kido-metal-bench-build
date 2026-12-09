#import <Foundation/Foundation.h>
#import <objc/runtime.h>
#include <time.h>
#include <pthread.h>
#include <stdio.h>
#include <stdarg.h>
#include <stdlib.h>
#include <string.h>

enum {
    TraceModeEmpty = 0,
    TraceModeSwizzle = 1,
    TraceModeMemory = 2,
    TraceModeLog = 3,
};

@interface KidoTraceState : NSObject {
@public
    uint64_t create_ns;
    uint64_t commit_start;
    uint64_t commit_end;
    uint64_t submit_start;
    uint64_t submit_end;
    uint64_t wait_start;
    uint64_t wait_end;
    uint64_t waitseq_start;
    uint64_t waitseq_end;
    uint64_t seq;
}
@end
@implementation KidoTraceState @end

static char g_state_key;
static pthread_mutex_t g_lock = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log;
static int g_mode = TraceModeLog;
static void *g_states[8192];
static int g_state_count;

static uint64_t trace_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void trace_write(const char *fmt, ...)
{
    pthread_mutex_lock(&g_lock);
    if (!g_log) {
        g_log = fopen("/bench/metaltrace-modes.log", "a");
        if (!g_log)
            g_log = fopen("/tmp/metaltrace-modes.log", "a");
        if (g_log)
            setvbuf(g_log, NULL, _IOLBF, 0);
    }
    if (g_log) {
        va_list ap;
        va_start(ap, fmt);
        vfprintf(g_log, fmt, ap);
        va_end(ap);
        fputc('\n', g_log);
    }
    pthread_mutex_unlock(&g_lock);
}

static KidoTraceState *trace_state(id obj, BOOL create)
{
    if (!obj || g_mode < TraceModeMemory) return nil;
    KidoTraceState *st = objc_getAssociatedObject(obj, &g_state_key);
    if (!st && create) {
        st = [KidoTraceState new];
        objc_setAssociatedObject(obj, &g_state_key, st, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        st->create_ns = trace_now();
        pthread_mutex_lock(&g_lock);
        if (g_state_count < (int)(sizeof(g_states) / sizeof(g_states[0])))
            g_states[g_state_count++] = (__bridge_retained void *)st;
        pthread_mutex_unlock(&g_lock);
    }
    return st;
}

static void trace_swap(Class cls, const char *original, const char *replacement)
{
    if (!cls) return;
    Method a = class_getInstanceMethod(cls, sel_registerName(original));
    Method b = class_getInstanceMethod(cls, sel_registerName(replacement));
    if (a && b)
        method_exchangeImplementations(a, b);
}

@interface KidoMTLCommandQueue : NSObject
- (id)commandBuffer;
@end

@interface KidoMTLCommandBuffer : NSObject
- (void)commit;
- (void)waitUntilCompleted;
- (BOOL)kidoSubmitOnHostAndCheckNeedsAsyncWait:(uint64_t *)seq;
- (void)kidoWaitAndFinalizeSeq:(uint64_t)seq;
- (void)kidoStartAsyncWaitWithSeq:(uint64_t)seq;
@end

@implementation KidoMTLCommandQueue (TraceModes)
- (id)trace_commandBuffer
{
    uint64_t t0 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    id cb = [self trace_commandBuffer];
    if (g_mode >= TraceModeMemory) {
        KidoTraceState *st = [KidoTraceState new];
        st->create_ns = t0;
        objc_setAssociatedObject(cb, &g_state_key, st, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        pthread_mutex_lock(&g_lock);
        if (g_state_count < (int)(sizeof(g_states) / sizeof(g_states[0])))
            g_states[g_state_count++] = (__bridge_retained void *)st;
        pthread_mutex_unlock(&g_lock);
        if (g_mode == TraceModeLog)
            trace_write("create cb=%p t=%llu", cb, (unsigned long long)t0);
    }
    return cb;
}
@end

@implementation KidoMTLCommandBuffer (TraceModes)
- (void)trace_commit
{
    uint64_t t0 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    KidoTraceState *st = trace_state(self, YES);
    if (st) st->commit_start = t0;
    if (g_mode == TraceModeLog) trace_write("commit_start cb=%p t=%llu", self, (unsigned long long)t0);
    [self trace_commit];
    uint64_t t1 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    if (st) st->commit_end = t1;
    if (g_mode == TraceModeLog) trace_write("commit_end cb=%p t=%llu dur_ns=%llu", self, (unsigned long long)t1, (unsigned long long)(t1 - t0));
}

- (void)trace_wait
{
    uint64_t t0 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    KidoTraceState *st = trace_state(self, YES);
    if (st) st->wait_start = t0;
    if (g_mode == TraceModeLog) trace_write("wait_start cb=%p t=%llu", self, (unsigned long long)t0);
    [self trace_wait];
    uint64_t t1 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    if (st) st->wait_end = t1;
    if (g_mode == TraceModeLog) trace_write("wait_end cb=%p t=%llu dur_ns=%llu", self, (unsigned long long)t1, (unsigned long long)(t1 - t0));
}

- (BOOL)trace_submit:(uint64_t *)seq
{
    uint64_t t0 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    KidoTraceState *st = trace_state(self, YES);
    if (st) st->submit_start = t0;
    if (g_mode == TraceModeLog) trace_write("submit_start cb=%p t=%llu", self, (unsigned long long)t0);
    BOOL r = [self trace_submit:seq];
    uint64_t t1 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    if (st) {
        st->submit_end = t1;
        st->seq = seq ? *seq : 0;
    }
    if (g_mode == TraceModeLog) trace_write("submit_end cb=%p t=%llu dur_ns=%llu seq=%llu", self, (unsigned long long)t1, (unsigned long long)(t1 - t0), (unsigned long long)(seq ? *seq : 0));
    return r;
}

- (void)trace_waitSeq:(uint64_t)seq
{
    uint64_t t0 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    KidoTraceState *st = trace_state(self, YES);
    if (st) st->waitseq_start = t0;
    if (g_mode == TraceModeLog) trace_write("waitseq_start cb=%p seq=%llu t=%llu", self, (unsigned long long)seq, (unsigned long long)t0);
    [self trace_waitSeq:seq];
    uint64_t t1 = (g_mode >= TraceModeMemory) ? trace_now() : 0;
    if (st) st->waitseq_end = t1;
    if (g_mode == TraceModeLog) trace_write("waitseq_end cb=%p seq=%llu t=%llu dur_ns=%llu", self, (unsigned long long)seq, (unsigned long long)t1, (unsigned long long)(t1 - t0));
}

- (void)trace_async:(uint64_t)seq
{
    if (g_mode == TraceModeLog) trace_write("async cb=%p seq=%llu", self, (unsigned long long)seq);
    [self trace_async:seq];
}
@end

__attribute__((destructor)) static void trace_dump(void)
{
    if (g_mode != TraceModeMemory) return;
    for (int i = 0; i < g_state_count; i++) {
        KidoTraceState *s = (__bridge KidoTraceState *)g_states[i];
        uint64_t submit = (s->submit_end >= s->submit_start) ? s->submit_end - s->submit_start : 0;
        uint64_t wait = (s->waitseq_end >= s->waitseq_start) ? s->waitseq_end - s->waitseq_start : 0;
        uint64_t commit = (s->commit_end >= s->commit_start) ? s->commit_end - s->commit_start : 0;
        trace_write("SUMMARY seq=%llu create=%llu commit_ns=%llu submit_ns=%llu wait_ns=%llu",
                    (unsigned long long)s->seq, (unsigned long long)s->create_ns,
                    (unsigned long long)commit, (unsigned long long)submit,
                    (unsigned long long)wait);
    }
}

__attribute__((constructor)) static void trace_setup(void)
{
    const char *m = getenv("KIDO_METATRACE_MODE");
    if (!m || strcmp(m, "empty") == 0) return;
    if (strcmp(m, "swizzle") == 0) g_mode = TraceModeSwizzle;
    else if (strcmp(m, "memory") == 0) g_mode = TraceModeMemory;
    else if (strcmp(m, "log") == 0) g_mode = TraceModeLog;
    else return;

    Class queue = objc_getClass("KidoMTLCommandQueue");
    Class buffer = objc_getClass("KidoMTLCommandBuffer");
    if (!queue || !buffer) return;
    trace_swap(queue, "commandBuffer", "trace_commandBuffer");
    trace_swap(buffer, "commit", "trace_commit");
    trace_swap(buffer, "waitUntilCompleted", "trace_wait");
    trace_swap(buffer, "kidoSubmitOnHostAndCheckNeedsAsyncWait:", "trace_submit:");
    trace_swap(buffer, "kidoWaitAndFinalizeSeq:", "trace_waitSeq:");
    trace_swap(buffer, "kidoStartAsyncWaitWithSeq:", "trace_async:");
}
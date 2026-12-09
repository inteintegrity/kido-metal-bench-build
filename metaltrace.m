#import <Foundation/Foundation.h>
#import <objc/runtime.h>
#include <time.h>
#include <pthread.h>
#include <stdio.h>
#include <stdarg.h>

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
    uint64_t async_start;
    uint64_t async_end;
}
@end
@implementation KidoTraceState @end

static char g_state_key;
static pthread_mutex_t g_log_lock = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_log;

static uint64_t trace_now(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC_RAW, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void trace_log(const char *fmt, ...)
{
    pthread_mutex_lock(&g_log_lock);
    if (!g_log) {
        g_log = fopen("/bench/metaltrace.log", "a");
        if (!g_log)
            g_log = fopen("/tmp/metaltrace.log", "a");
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
    pthread_mutex_unlock(&g_log_lock);
}

static KidoTraceState *trace_state(id obj, BOOL create)
{
    if (!obj) return nil;
    KidoTraceState *st = objc_getAssociatedObject(obj, &g_state_key);
    if (!st && create) {
        st = [KidoTraceState new];
        objc_setAssociatedObject(obj, &g_state_key, st, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
        st->create_ns = trace_now();
        trace_log("state_late obj=%p t=%llu", obj, (unsigned long long)st->create_ns);
    }
    return st;
}

static void trace_swap(Class cls, const char *original, const char *replacement)
{
    if (!cls) {
        trace_log("swizzle_skip class=null method=%s", original);
        return;
    }
    Method a = class_getInstanceMethod(cls, sel_registerName(original));
    Method b = class_getInstanceMethod(cls, sel_registerName(replacement));
    if (!a || !b) {
        trace_log("swizzle_skip class=%s method=%s a=%p b=%p",
                  class_getName(cls), original, (void *)a, (void *)b);
        return;
    }
    method_exchangeImplementations(a, b);
    trace_log("swizzle_ok class=%s method=%s", class_getName(cls), original);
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

@implementation KidoMTLCommandQueue (Trace)
- (id)trace_commandBuffer
{
    uint64_t t0 = trace_now();
    id cb = [self trace_commandBuffer];
    KidoTraceState *st = [KidoTraceState new];
    st->create_ns = t0;
    objc_setAssociatedObject(cb, &g_state_key, st, OBJC_ASSOCIATION_RETAIN_NONATOMIC);
    trace_log("create queue=%p cb=%p t=%llu", self, cb, (unsigned long long)t0);
    return cb;
}
@end

@implementation KidoMTLCommandBuffer (Trace)
- (void)trace_commit
{
    KidoTraceState *st = trace_state(self, YES);
    uint64_t t0 = trace_now();
    if (st) st->commit_start = t0;
    trace_log("commit_start cb=%p t=%llu", self, (unsigned long long)t0);
    [self trace_commit];
    uint64_t t1 = trace_now();
    if (st) st->commit_end = t1;
    trace_log("commit_end cb=%p t=%llu dur_ns=%llu", self, (unsigned long long)t1,
              (unsigned long long)(t1 - t0));
}

- (void)trace_wait
{
    KidoTraceState *st = trace_state(self, YES);
    uint64_t t0 = trace_now();
    if (st) st->wait_start = t0;
    trace_log("wait_start cb=%p t=%llu", self, (unsigned long long)t0);
    [self trace_wait];
    uint64_t t1 = trace_now();
    if (st) st->wait_end = t1;
    trace_log("wait_end cb=%p t=%llu dur_ns=%llu", self, (unsigned long long)t1,
              (unsigned long long)(t1 - t0));
}

- (BOOL)trace_submit:(uint64_t *)seq
{
    KidoTraceState *st = trace_state(self, YES);
    uint64_t t0 = trace_now();
    if (st) st->submit_start = t0;
    trace_log("submit_start cb=%p t=%llu", self, (unsigned long long)t0);
    BOOL r = [self trace_submit:seq];
    uint64_t t1 = trace_now();
    if (st) st->submit_end = t1;
    trace_log("submit_end cb=%p t=%llu dur_ns=%llu seq=%llu", self,
              (unsigned long long)t1, (unsigned long long)(t1 - t0),
              (unsigned long long)(seq ? *seq : 0));
    return r;
}

- (void)trace_waitSeq:(uint64_t)seq
{
    KidoTraceState *st = trace_state(self, YES);
    uint64_t t0 = trace_now();
    if (st) st->waitseq_start = t0;
    trace_log("waitseq_start cb=%p seq=%llu t=%llu", self, (unsigned long long)seq,
              (unsigned long long)t0);
    [self trace_waitSeq:seq];
    uint64_t t1 = trace_now();
    if (st) st->waitseq_end = t1;
    trace_log("waitseq_end cb=%p seq=%llu t=%llu dur_ns=%llu", self,
              (unsigned long long)seq, (unsigned long long)t1,
              (unsigned long long)(t1 - t0));
}

- (void)trace_async:(uint64_t)seq
{
    KidoTraceState *st = trace_state(self, YES);
    uint64_t t0 = trace_now();
    if (st) st->async_start = t0;
    trace_log("async_start cb=%p seq=%llu t=%llu", self, (unsigned long long)seq,
              (unsigned long long)t0);
    [self trace_async:seq];
    uint64_t t1 = trace_now();
    if (st) st->async_end = t1;
    trace_log("async_end cb=%p seq=%llu t=%llu dur_ns=%llu", self,
              (unsigned long long)seq, (unsigned long long)t1,
              (unsigned long long)(t1 - t0));
}
@end

__attribute__((constructor)) static void trace_setup(void)
{
    Class queue = objc_getClass("KidoMTLCommandQueue");
    Class buffer = objc_getClass("KidoMTLCommandBuffer");
    trace_log("loaded queue=%p buffer=%p", (void *)(__bridge void *)queue, (void *)(__bridge void *)buffer);
    trace_swap(queue, "commandBuffer", "trace_commandBuffer");
    trace_swap(buffer, "commit", "trace_commit");
    trace_swap(buffer, "waitUntilCompleted", "trace_wait");
    trace_swap(buffer, "kidoSubmitOnHostAndCheckNeedsAsyncWait:", "trace_submit:");
    trace_swap(buffer, "kidoWaitAndFinalizeSeq:", "trace_waitSeq:");
    trace_swap(buffer, "kidoStartAsyncWaitWithSeq:", "trace_async:");
}
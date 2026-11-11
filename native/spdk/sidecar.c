/* SPDX-License-Identifier: MIT */
#include "spdk/stdinc.h"
#include "spdk/bdev.h"
#include "spdk/crc32.h"
#include "spdk/env.h"
#include "spdk/event.h"
#include "spdk/log.h"
#include "spdk/nvme_spec.h"
#include "spdk/thread.h"
#include "spdk/uuid.h"
#include <arpa/inet.h>
#include <endian.h>
#include <pthread.h>
#include <stdatomic.h>
#include <sched.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>

#define PAGE 4096U
#define BEGIN_BYTES (2U * PAGE)
#define CHUNK (1024U * 1024U)
#define MAX_KEY 4096U
#define MAX_DEVS 16U
#define BUCKETS 65536U
#define DATA_START (3U * PAGE)
#define MAX_CLIENTS 128U
#define WRITE_SLOTS 2U
#define WIRE_MAGIC "CSP1"
enum { HELLO=1, PUT, IMMUTABLE, GET, STAT, DELETE_OP, LIST };
enum { OK=0, NOT_FOUND, EXISTS, INVALID, IO_ERROR, CORRUPT };
enum { READ_IO, WRITE_IO, FLUSH_IO };

struct extent { uint64_t start, end, size, mtime, seq; uint32_t crc; bool deleted; };
struct entry { struct entry *next; char *key; struct extent extent; };
struct device;
struct io_request {
 struct device *dev; int kind, result; void *buffer; uint64_t offset, length;
 pthread_mutex_t mutex; pthread_cond_t cond; bool done;
 struct spdk_bdev_io_wait_entry wait; struct spdk_nvme_cmd cmd;
};
struct write_slot { uint8_t *buffer; struct io_request request; bool pending; };
struct device {
 char *name; struct spdk_bdev *bdev; struct spdk_bdev_desc *desc; struct spdk_io_channel *channel;
 pthread_mutex_t writer; uint64_t bytes, seq, end; uint32_t block; bool write_failed, nvme_no_write_cache;
 struct write_slot writes[WRITE_SLOTS];
};
struct client { pthread_t thread; int fd; bool started; uint8_t *buffer; size_t buffer_size; };
static struct device devices[MAX_DEVS];
static unsigned device_count, client_count=128;
static size_t max_entries=1048576, entry_count;
static struct entry *index_buckets[BUCKETS];
static pthread_mutex_t index_mutex=PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t clients_mutex=PTHREAD_MUTEX_INITIALIZER;
static struct client clients[MAX_CLIENTS];
static struct spdk_thread *app_thread;
static struct spdk_poller *stop_poller;
static pthread_t initializer;
static bool initializer_started;
static atomic_bool init_done, stopping;
static atomic_uint running_clients;
static atomic_int listener=-1, exit_status;
static ino_t socket_inode;
static char *socket_path, *member_names, *replace_identity;
static bool format_requested;
static cpu_set_t worker_cpus;
static uint8_t store_uuid[16];
static char identity[64];

static uint32_t crc_update(uint32_t previous,const void *data,size_t len) { return ~spdk_crc32c_update(data,len,~previous); }
static uint32_t checksum(const void *data,size_t len) { return crc_update(0,data,len); }
static void put32(void *p,uint32_t n) { n=htole32(n);memcpy(p,&n,4); }
static void put64(void *p,uint64_t n) { n=htole64(n);memcpy(p,&n,8); }
static uint32_t get32(const void *p) { uint32_t n;memcpy(&n,p,4);return le32toh(n); }
static uint64_t get64(const void *p) { uint64_t n;memcpy(&n,p,8);return le64toh(n); }
static void be32(void *p,uint32_t n) { n=htonl(n);memcpy(p,&n,4); }
static void be64(void *p,uint64_t n) { n=htobe64(n);memcpy(p,&n,8); }
static uint32_t from_be32(const void *p) { uint32_t n;memcpy(&n,p,4);return ntohl(n); }
static uint64_t from_be64(const void *p) { uint64_t n;memcpy(&n,p,8);return be64toh(n); }
static uint64_t rounded(uint64_t n) { return (n+PAGE-1)&~((uint64_t)PAGE-1); }
static void seal(void *p,size_t length) { put32((char *)p+length-4,checksum(p,length-4)); }
static bool valid(const void *p,size_t length) { return get32((const char *)p+length-4)==checksum(p,length-4); }
static uint64_t now_ns(void) { struct timespec t;clock_gettime(CLOCK_REALTIME,&t);return (uint64_t)t.tv_sec*1000000000ULL+t.tv_nsec; }
static void *dma_alloc(size_t size) { return spdk_zmalloc(size,PAGE,NULL,SPDK_ENV_LCORE_ID_ANY,SPDK_MALLOC_DMA); }
// GET joins each completion before reusing this worker's bounded DMA workspace.
// Keep it across requests/connections; a failed growth preserves the old buffer.
static uint8_t *client_buffer(struct client *c,size_t size) {
 if(size<=c->buffer_size)return c->buffer;
 uint8_t *next=dma_alloc(size);if(!next)return NULL;
 spdk_free(c->buffer);c->buffer=next;c->buffer_size=size;return next;
}

static void io_done(struct spdk_bdev_io *io,bool success,void *arg) {
 struct io_request *r=arg;spdk_bdev_free_io(io);
 pthread_mutex_lock(&r->mutex);r->result=success?0:-EIO;r->done=true;pthread_cond_signal(&r->cond);pthread_mutex_unlock(&r->mutex);
}
static void io_finish_error(struct io_request *r,int result) {
 pthread_mutex_lock(&r->mutex);r->result=result;r->done=true;pthread_cond_signal(&r->cond);pthread_mutex_unlock(&r->mutex);
}
static void io_submit(void *arg) {
 struct io_request *r=arg;int rc;
 if(r->kind==READ_IO) rc=spdk_bdev_read(r->dev->desc,r->dev->channel,r->buffer,r->offset,r->length,io_done,r);
 else if(r->kind==WRITE_IO) rc=spdk_bdev_write(r->dev->desc,r->dev->channel,r->buffer,r->offset,r->length,io_done,r);
 else if(!spdk_bdev_has_write_cache(r->dev->bdev)) { io_finish_error(r,0);return; }
 else if(!strcmp(spdk_bdev_get_module_name(r->dev->bdev),"nvme")) {
  memset(&r->cmd,0,sizeof(r->cmd));r->cmd.opc=SPDK_NVME_OPC_FLUSH;
  rc=spdk_bdev_nvme_io_passthru(r->dev->desc,r->dev->channel,&r->cmd,NULL,0,io_done,r);
 } else rc=spdk_bdev_flush(r->dev->desc,r->dev->channel,0,r->dev->bytes,io_done,r);
 if(rc==-ENOMEM) {
  r->wait.bdev=r->dev->bdev;r->wait.cb_fn=io_submit;r->wait.cb_arg=r;
  rc=spdk_bdev_queue_io_wait(r->dev->bdev,r->dev->channel,&r->wait);
  if(!rc)return;
 } else if(!rc)return;
 io_finish_error(r,rc);
}
static int io_start(struct io_request *r,struct device *dev,int kind,void *buffer,uint64_t offset,uint64_t length) {
 *r=(struct io_request){.dev=dev,.kind=kind,.buffer=buffer,.offset=offset,.length=length};
 int rc=pthread_mutex_init(&r->mutex,NULL);if(rc)return -rc;
 rc=pthread_cond_init(&r->cond,NULL);if(rc) { pthread_mutex_destroy(&r->mutex);return -rc; }
 rc=spdk_thread_send_msg(app_thread,io_submit,r);
 if(rc) { pthread_cond_destroy(&r->cond);pthread_mutex_destroy(&r->mutex); }
 return rc;
}
static int io_wait(struct io_request *r) {
 pthread_mutex_lock(&r->mutex);while(!r->done)pthread_cond_wait(&r->cond,&r->mutex);
 int rc=r->result;pthread_mutex_unlock(&r->mutex);
 pthread_cond_destroy(&r->cond);pthread_mutex_destroy(&r->mutex);return rc;
}
static int io_call(struct device *dev,int kind,void *buffer,uint64_t offset,uint64_t length) {
 struct io_request r;int rc=io_start(&r,dev,kind,buffer,offset,length);return rc?rc:io_wait(&r);
}
// The member writer owns both slots. A slot's request and DMA stay untouched
// until completion, including bdev -ENOMEM retries queued by io_submit.
static int write_wait(struct write_slot *slot) {
 if(!slot->pending)return 0;
 int rc=io_wait(&slot->request);slot->pending=false;return rc;
}
static int write_drain(struct device *d) {
 int first=0;for(unsigned i=0;i<WRITE_SLOTS;i++) { int rc=write_wait(&d->writes[i]);if(!first)first=rc; }return first;
}
static int flush_device(struct device *dev) {
 // Direct NVMe without a volatile cache already acknowledges durable writes.
 // Prior writes have joined; an empty reactor round trip adds no ordering.
 if(dev->nvme_no_write_cache)return 0;
 return io_call(dev,FLUSH_IO,NULL,0,0);
}
static struct entry *find_entry(const char *key) {
 struct entry *e=index_buckets[checksum(key,strlen(key))%BUCKETS];
 for(;e;e=e->next)if(!strcmp(e->key,key))return e;
 return NULL;
}
static bool lookup(const char *key,struct extent *extent) {
 pthread_mutex_lock(&index_mutex);struct entry *e=find_entry(key);
 bool found=e&&!e->extent.deleted;if(found)*extent=e->extent;
 pthread_mutex_unlock(&index_mutex);return found;
}
static int publish(const char *key,const struct extent *extent) {
 pthread_mutex_lock(&index_mutex);struct entry *e=find_entry(key);
 if(!e) {
  if(entry_count>=max_entries) { pthread_mutex_unlock(&index_mutex);return -ENOSPC; }
  e=calloc(1,sizeof(*e));if(e)e->key=strdup(key);
  if(!e||!e->key) { if(e)free(e);pthread_mutex_unlock(&index_mutex);return -ENOMEM; }
  unsigned bucket=checksum(key,strlen(key))%BUCKETS;e->next=index_buckets[bucket];index_buckets[bucket]=e;entry_count++;
 }
 e->extent=*extent;pthread_mutex_unlock(&index_mutex);return 0;
}
static struct entry *reserve_entry(const char *key,bool *created,int *rc) {
 pthread_mutex_lock(&index_mutex);struct entry *e=find_entry(key);*created=false;
 if(!e) {
  if(entry_count>=max_entries)*rc=-ENOSPC;
  else {
   e=calloc(1,sizeof(*e));if(e)e->key=strdup(key);
   if(!e||!e->key) { if(e)free(e);e=NULL;*rc=-ENOMEM; }
   else { unsigned bucket=checksum(key,strlen(key))%BUCKETS;e->extent.deleted=true;e->next=index_buckets[bucket];index_buckets[bucket]=e;entry_count++;*created=true; }
  }
 }
 pthread_mutex_unlock(&index_mutex);return e;
}
static void discard_reservation(struct entry *target) {
 pthread_mutex_lock(&index_mutex);unsigned bucket=checksum(target->key,strlen(target->key))%BUCKETS;struct entry **at=&index_buckets[bucket];
 while(*at&&*at!=target)at=&(*at)->next;
 if(*at) { *at=target->next;entry_count--;free(target->key);free(target); }
 pthread_mutex_unlock(&index_mutex);
}
static struct device *key_device(const char *key) { return &devices[checksum(key,strlen(key))%device_count]; }

static void make_anchor(uint8_t *block,struct device *d,uint64_t seq,uint64_t end) {
 memset(block,0,PAGE);memcpy(block,"CPFSAN01",8);put32(block+8,1);put64(block+16,seq);put64(block+24,end);
 memcpy(block+32,store_uuid,16);put32(block+48,(uint32_t)(d-devices));seal(block,PAGE);
}
static bool check_anchor(const uint8_t *b,struct device *d) {
 uint64_t end=get64(b+24);
 return !memcmp(b,"CPFSAN01",8)&&get32(b+8)==1&&valid(b,PAGE)&&!memcmp(b+32,store_uuid,16)&&get32(b+48)==(uint32_t)(d-devices)&&end>=DATA_START&&end<=d->bytes-PAGE&&end%PAGE==0;
}
static void make_super(uint8_t *b,unsigned index) {
 memset(b,0,PAGE);memcpy(b,"CPFSSP01",8);put32(b+8,1);put32(b+12,device_count);put32(b+16,index);put32(b+20,devices[index].block);put64(b+24,devices[index].bytes);memcpy(b+32,store_uuid,16);
 for(unsigned i=0;i<device_count;i++) { memcpy(b+64+i*16,spdk_bdev_get_uuid(devices[i].bdev),16);put64(b+384+i*8,devices[i].bytes);put32(b+512+i*4,devices[i].block); }
 seal(b,PAGE);
}
static bool check_super(const uint8_t *b,unsigned index) {
 if(memcmp(b,"CPFSSP01",8)||get32(b+8)!=1||get32(b+12)!=device_count||get32(b+16)!=index||get32(b+20)!=devices[index].block||get64(b+24)!=devices[index].bytes||!valid(b,PAGE))return false;
 for(unsigned i=0;i<device_count;i++)if(memcmp(b+64+i*16,spdk_bdev_get_uuid(devices[i].bdev),16)||get64(b+384+i*8)!=devices[i].bytes||get32(b+512+i*4)!=devices[i].block)return false;
 return true;
}
static bool same_generation(const uint8_t *b,size_t at) { return !memcmp(b+at,store_uuid,16); }
static int recover_device(struct device *d) {
 uint8_t *buffer=dma_alloc(BEGIN_BYTES);if(!buffer)return -ENOMEM;
 int rc=io_call(d,READ_IO,buffer,PAGE,PAGE*2);if(rc)goto done;
 bool a=check_anchor(buffer,d),b=check_anchor(buffer+PAGE,d);
 if(!a&&!b) { rc=-EILSEQ;goto done; }
 uint8_t *anchor=(!a||(b&&get64(buffer+PAGE+16)>get64(buffer+16)))?buffer+PAGE:buffer;
 d->seq=get64(anchor+16);d->end=get64(anchor+24);
 uint64_t cursor=DATA_START,seq=0;
 while(cursor<d->end) {
  uint64_t start=cursor;rc=io_call(d,READ_IO,buffer,cursor,BEGIN_BYTES);if(rc)goto done;
  uint32_t op=get32(buffer+8),keylen=get32(buffer+12);uint64_t hint=get64(buffer+24),mtime=get64(buffer+32);
  if(memcmp(buffer,"CPFSBG01",8)||!valid(buffer,BEGIN_BYTES)||!same_generation(buffer,40)||get64(buffer+16)!=++seq||(op!=PUT&&op!=DELETE_OP)||!keylen||keylen>MAX_KEY) { rc=-EILSEQ;goto done; }
  char key[MAX_KEY+1];memcpy(key,buffer+64,keylen);key[keylen]=0;
  if(strlen(key)!=keylen||key_device(key)!=d) { rc=-EILSEQ;goto done; }
  cursor+=BEGIN_BYTES;uint64_t size=0,frames=0;
  for(;;) {
   if(cursor+PAGE>d->end) { rc=-EILSEQ;goto done; }
   rc=io_call(d,READ_IO,buffer,cursor,PAGE);if(rc)goto done;
   if(!memcmp(buffer,"CPFSDT01",8)) {
    uint32_t len=get32(buffer+8);
    if(!valid(buffer,PAGE)||!same_generation(buffer,32)||get64(buffer+16)!=seq||get64(buffer+24)!=frames||!len||len>CHUNK||op!=PUT||cursor+PAGE+rounded(len)>d->end) { rc=-EILSEQ;goto done; }
    size+=len;frames++;cursor+=PAGE+rounded(len);continue;
   }
   if(memcmp(buffer,"CPFSCM01",8)||!valid(buffer,PAGE)||!same_generation(buffer,56)||get64(buffer+8)!=seq||get64(buffer+16)!=start||get64(buffer+24)!=cursor+PAGE||get64(buffer+32)!=size||get32(buffer+44)!=op||get64(buffer+48)!=frames||(hint!=UINT64_MAX&&hint!=size)) { rc=-EILSEQ;goto done; }
   cursor+=PAGE;
   struct extent extent={.start=start,.end=cursor,.size=size,.mtime=mtime,.seq=seq,.crc=get32(buffer+40),.deleted=op==DELETE_OP};
   rc=publish(key,&extent);if(rc)goto done;break;
  }
 }
 if(cursor!=d->end||seq!=d->seq) { rc=-EILSEQ;goto done; }
 memset(buffer,0,PAGE);rc=io_call(d,WRITE_IO,buffer,d->end,PAGE);if(!rc)rc=flush_device(d);
 done:spdk_free(buffer);return rc;
}

static int read_exact(int fd,void *buffer,size_t length) {
 size_t at=0;while(at<length) { ssize_t n=recv(fd,(char *)buffer+at,length-at,0);if(n<0&&errno==EINTR)continue;if(n<=0)return -1;at+=(size_t)n; }return 0;
}
static int write_exact(int fd,const void *buffer,size_t length) {
 size_t at=0;while(at<length) { ssize_t n=send(fd,(const char *)buffer+at,length-at,MSG_NOSIGNAL);if(n<0&&errno==EINTR)continue;if(n<=0)return -1;at+=(size_t)n; }return 0;
}
static int response(int fd,unsigned op,unsigned status,uint64_t size,uint64_t crc,const char *message) {
 uint8_t b[32]={0};memcpy(b,WIRE_MAGIC,4);uint16_t n=htons((uint16_t)op);memcpy(b+4,&n,2);n=htons((uint16_t)status);memcpy(b+6,&n,2);
 if(status) { size=strlen(message);crc=0; }
 be64(b+16,size);be64(b+24,crc);
 if(write_exact(fd,b,sizeof(b)))return -1;
 return status?write_exact(fd,message,(size_t)size):0;
}
static unsigned error_status(int rc) { return rc==-EILSEQ?CORRUPT:rc==-EINVAL?INVALID:IO_ERROR; }
static const char *error_message(int rc) {
 if(rc==-ENOSPC)return "ENOSPC: append log or index capacity exhausted; v1 does not reclaim deleted extents";
 if(rc==-EILSEQ)return "object log or content checksum corrupt";
 if(rc==-EINVAL)return "invalid object size, frame or checksum";
 if(rc==-ENOMEM)return "object service memory allocation failed";
 return "persistent object I/O failed; restart required before further mutations on this member";
}
static bool valid_key(const char *key,bool prefix) {
 size_t n=strlen(key);if(!n)return prefix;
 if(n>MAX_KEY||key[0]=='/'||strchr(key,'\\'))return false;
 const char *p=key;while(*p) { const char *e=strchr(p,'/');size_t len=e?(size_t)(e-p):strlen(p);if(!len||(len==1&&p[0]=='.')||(len==2&&p[0]=='.'&&p[1]=='.'))return false;if(!e)break;p=e+1;if(!*p)return prefix; }
 return true;
}
static int append_data(struct device *d,struct write_slot *slot,size_t length,uint64_t *cursor,uint64_t seq,uint64_t frame,uint32_t prefix_crc) {
 uint8_t *buffer=slot->buffer;
 uint64_t bytes=PAGE+rounded(length);if(*cursor>d->bytes||bytes+PAGE*2>d->bytes-*cursor)return -ENOSPC;
 // At the first DATA boundary the upload prefix consists of this frame alone.
 uint32_t data_crc=frame?checksum(buffer+PAGE,length):prefix_crc;
 memset(buffer,0,PAGE);memcpy(buffer,"CPFSDT01",8);put32(buffer+8,(uint32_t)length);put32(buffer+12,data_crc);put64(buffer+16,seq);put64(buffer+24,frame);memcpy(buffer+32,store_uuid,16);seal(buffer,PAGE);
 memset(buffer+PAGE+length,0,(size_t)(rounded(length)-length));
 int rc=io_start(&slot->request,d,WRITE_IO,buffer,*cursor,bytes);
 if(!rc) { slot->pending=true;*cursor+=bytes; }return rc;
}
static int append_commit(struct device *d,uint8_t *buffer,uint64_t start,uint64_t cursor,uint64_t seq,uint64_t size,uint32_t crc,unsigned op,uint64_t frames) {
 int rc=flush_device(d);if(rc)return rc;
 memset(buffer,0,PAGE);memcpy(buffer,"CPFSCM01",8);put64(buffer+8,seq);put64(buffer+16,start);put64(buffer+24,cursor+PAGE);put64(buffer+32,size);put32(buffer+40,crc);put32(buffer+44,op);put64(buffer+48,frames);memcpy(buffer+56,store_uuid,16);seal(buffer,PAGE);
 rc=io_call(d,WRITE_IO,buffer,cursor,PAGE);if(rc)return rc;
 rc=flush_device(d);if(rc)return rc;
 make_anchor(buffer,d,seq,cursor+PAGE);
 rc=io_call(d,WRITE_IO,buffer,(seq%2?PAGE*2:PAGE),PAGE);if(rc)return rc;
 rc=flush_device(d);if(!rc) { d->seq=seq;d->end=cursor+PAGE; }return rc;
}
static int mutate(struct client *c,unsigned op,const char *key,uint64_t hint) {
 int fd=c->fd;
 struct device *d=key_device(key);pthread_mutex_lock(&d->writer);
 struct extent old={0};bool found=lookup(key,&old);int rc=0,io_error=0;unsigned status=OK;bool close_stream=false;
 if(d->write_failed)rc=-EIO;
 if(op==IMMUTABLE&&found)status=EXISTS;
 if(op==DELETE_OP&&!found)status=NOT_FOUND;
 bool created=false,committed=false;struct entry *reserved=NULL;
 if(!rc&&status==OK)reserved=reserve_entry(key,&created,&rc);
 uint8_t *begin=d->writes[0].buffer;
 uint64_t start=d->end,cursor=start+BEGIN_BYTES,seq=d->seq+1,mtime=now_ns();
 if(!rc&&status==OK) {
  if(start>d->bytes||BEGIN_BYTES+PAGE*2>d->bytes-start)rc=-ENOSPC;
  else { memset(begin,0,BEGIN_BYTES);memcpy(begin,"CPFSBG01",8);put32(begin+8,op==DELETE_OP?DELETE_OP:PUT);put32(begin+12,(uint32_t)strlen(key));put64(begin+16,seq);put64(begin+24,op==DELETE_OP?0:hint);put64(begin+32,mtime);memcpy(begin+40,store_uuid,16);memcpy(begin+64,key,strlen(key));seal(begin,BEGIN_BYTES);rc=io_call(d,WRITE_IO,begin,start,BEGIN_BYTES);if(rc)io_error=rc; }
 }
 uint64_t total=0,frames=0;uint32_t crc=0;size_t used=0;
 if(op!=DELETE_OP) {
  uint8_t scratch[65536];
  for(;;) {
   uint8_t wire[4];if(read_exact(fd,wire,4)) { rc=-ECONNRESET;close_stream=true;goto finished; }
   uint32_t len=from_be32(wire);if(!len)break;
   if(len>CHUNK) { rc=-EPROTO;close_stream=true;goto finished; }
   while(len) {
    size_t amount=len;uint8_t *target=scratch;struct write_slot *slot=NULL;
    if(!rc&&status==OK) {
     slot=&d->writes[frames%WRITE_SLOTS];
     // Join before recv can overwrite a slot still owned by an in-flight I/O.
     // On failure no wire bytes were consumed; drain them via scratch instead.
     if(!used) { rc=write_wait(slot);if(rc) { io_error=rc;continue; } }
     if(amount>CHUNK-used)amount=CHUNK-used;
     target=slot->buffer+PAGE+used;
    } else if(amount>sizeof(scratch))amount=sizeof(scratch);
    if(total>INT64_MAX-amount) { rc=-EINVAL;close_stream=true;goto finished; }
    if(read_exact(fd,target,amount)) { rc=-ECONNRESET;close_stream=true;goto finished; }
    crc=crc_update(crc,target,amount);total+=amount;len-=(uint32_t)amount;
    if(slot) {
     used+=amount;
     if(used==CHUNK) { rc=append_data(d,slot,used,&cursor,seq,frames++,crc);used=0;if(rc&&rc!=-ENOSPC)io_error=rc; }
    }
   }
  }
  uint8_t trailer[16];if(read_exact(fd,trailer,sizeof(trailer))) { rc=-ECONNRESET;close_stream=true;goto finished; }
  if(!rc&&(from_be64(trailer)!=total||from_be64(trailer+8)!=crc||(hint!=UINT64_MAX&&hint!=total)))rc=-EINVAL;
 }
 if(!rc&&status==OK&&used) {
  struct write_slot *slot=&d->writes[frames%WRITE_SLOTS];rc=append_data(d,slot,used,&cursor,seq,frames++,crc);if(rc&&rc!=-ENOSPC)io_error=rc;
 }
 // Drain before COMMIT can overwrite slot zero, even when the upload failed.
 { int pending=write_drain(d);if(pending&&!io_error)io_error=pending; }
 if(io_error)rc=io_error;
 if(!rc&&status==OK) {
  rc=append_commit(d,begin,start,cursor,seq,total,crc,op==DELETE_OP?DELETE_OP:PUT,frames);
  if(!rc) { struct extent extent={.start=start,.end=d->end,.size=total,.mtime=mtime,.seq=seq,.crc=crc,.deleted=op==DELETE_OP};pthread_mutex_lock(&index_mutex);reserved->extent=extent;pthread_mutex_unlock(&index_mutex);committed=true; }
 }
 finished:
 // Early disconnect/protocol exits must join every old write before the next
 // mutation can reuse d->end, a DMA slot, or its embedded completion request.
 { int pending=write_drain(d);if(pending&&!io_error)io_error=pending; }
 if(io_error)rc=io_error;
 if(created&&!committed)discard_reservation(reserved);
 if(rc&&rc!=-EINVAL&&rc!=-ENOSPC&&rc!=-ECONNRESET&&rc!=-EPROTO)d->write_failed=true;
 pthread_mutex_unlock(&d->writer);
 if(close_stream)return -1;
 if(rc)return response(fd,op,error_status(rc),0,0,error_message(rc));
 if(status)return response(fd,op,status,0,0,status==EXISTS?"object already exists":"object not found");
 return response(fd,op,OK,0,0,NULL);
}
static int get_object(struct client *c,unsigned op,const char *key) {
 int fd=c->fd;
 struct extent e;if(!lookup(key,&e))return response(fd,op,NOT_FOUND,0,0,"object not found");
 if(response(fd,op,OK,e.size,e.crc,NULL))return -1;
 if(op==STAT) { uint8_t t[8];be64(t,e.mtime);return write_exact(fd,t,8); }
 struct device *d=key_device(key);
 if(e.end>d->bytes||e.end<PAGE||e.start%PAGE||e.end%PAGE||e.start>e.end-PAGE||BEGIN_BYTES>e.end-PAGE-e.start)return -1;
 uint64_t cursor=e.start+BEGIN_BYTES,data_end=e.end-PAGE,total=0,frame=0;uint32_t crc=0;int rc=0;
 if(!e.size)return e.crc?-1:0;
 uint64_t capacity=data_end-cursor;if(capacity>PAGE+CHUNK)capacity=PAGE+CHUNK;
 if(capacity<PAGE*2)return -1;
 uint8_t *buffer=client_buffer(c,(size_t)capacity);if(!buffer)return -1;
 while(total<e.size) {
  if(cursor>data_end||data_end-cursor<PAGE*2) { rc=-EILSEQ;break; }
  // The immutable committed DATA region bounds every read. Short legal frames
  // may prefetch later DATA bytes; consume only this frame and advance by len.
  uint64_t bytes=data_end-cursor;if(bytes>capacity)bytes=capacity;
  rc=io_call(d,READ_IO,buffer,cursor,bytes);if(rc)break;
  uint32_t len=get32(buffer+8),stored=get32(buffer+12);
  if(memcmp(buffer,"CPFSDT01",8)||!valid(buffer,PAGE)||!same_generation(buffer,32)||get64(buffer+16)!=e.seq||get64(buffer+24)!=frame++||!len||len>CHUNK||len>e.size-total||rounded(len)>bytes-PAGE) { rc=-EILSEQ;break; }
  uint32_t actual=checksum(buffer+PAGE,len);if(stored!=actual) { rc=-EILSEQ;break; }
  // The verified first-frame CRC is also the initial whole-object prefix CRC.
  crc=total?crc_update(crc,buffer+PAGE,len):actual;
  if(write_exact(fd,buffer+PAGE,len)) { rc=-ECONNRESET;break; }
  total+=len;cursor+=PAGE+rounded(len);
 }
 if(total!=e.size||crc!=e.crc)rc=-EILSEQ;
 return rc?-1:0;
}
struct listing { char *key; struct extent extent; };
static int compare_listing(const void *a,const void *b) { return strcmp(((const struct listing *)a)->key,((const struct listing *)b)->key); }
static int list_objects(int fd,const char *prefix) {
 pthread_mutex_lock(&index_mutex);struct listing *items=calloc(entry_count?entry_count:1,sizeof(*items));size_t count=0;bool failed=!items;
 if(items)for(unsigned i=0;i<BUCKETS&&!failed;i++)for(struct entry *e=index_buckets[i];e;e=e->next)if(!e->extent.deleted&&!strncmp(e->key,prefix,strlen(prefix))) { items[count].key=strdup(e->key);if(!items[count].key) { failed=true;break; }items[count++].extent=e->extent; }
 pthread_mutex_unlock(&index_mutex);int rc=0;
 if(failed)rc=response(fd,LIST,IO_ERROR,0,0,"list snapshot allocation failed");
 else {
  qsort(items,count,sizeof(*items),compare_listing);rc=response(fd,LIST,OK,0,0,NULL);
  for(size_t i=0;i<count&&!rc;i++) { uint8_t h[28];size_t n=strlen(items[i].key);be32(h,(uint32_t)n);be64(h+4,items[i].extent.size);be64(h+12,items[i].extent.mtime);be64(h+20,items[i].extent.crc);rc=write_exact(fd,h,sizeof(h));if(!rc)rc=write_exact(fd,items[i].key,n); }
  uint32_t end=0;if(!rc)rc=write_exact(fd,&end,4);
 }
 for(size_t i=0;i<count;i++)free(items[i].key);
 free(items);return rc;
}
static int serve_request(struct client *c) {
 int fd=c->fd;
 uint8_t h[32];if(read_exact(fd,h,sizeof(h)))return -1;
 uint16_t op,request_status;memcpy(&op,h+4,2);op=ntohs(op);memcpy(&request_status,h+6,2);request_status=ntohs(request_status);
 uint32_t len=from_be32(h+8);uint64_t size=from_be64(h+16);
 if(memcmp(h,WIRE_MAGIC,4)||request_status||from_be32(h+12)||from_be64(h+24)||op<HELLO||op>LIST||len>MAX_KEY)return -1;
 char key[MAX_KEY+1];if(read_exact(fd,key,len))return -1;key[len]=0;
 if(strlen(key)!=len)return -1;
 if(op==HELLO) { if(len||size)return response(fd,op,INVALID,0,0,"HELLO requires empty key/body");if(response(fd,op,OK,strlen(identity),0,NULL))return -1;return write_exact(fd,identity,strlen(identity)); }
 if(!valid_key(key,op==LIST))return -1;
 if(op==PUT||op==IMMUTABLE)return mutate(c,op,key,size);
 if(size)return response(fd,op,INVALID,0,0,"unexpected request body");
 if(op==GET||op==STAT)return get_object(c,op,key);
 if(op==DELETE_OP)return mutate(c,op,key,0);
 return list_objects(fd,key);
}
static void *client_worker(void *arg) {
 struct client *c=arg;
 int affinity=pthread_setaffinity_np(pthread_self(),sizeof(worker_cpus),&worker_cpus);
 if(affinity)fprintf(stderr,"socket worker affinity: %s\n",strerror(affinity));
 while(!atomic_load(&stopping)) {
  int fd=accept4(listener,NULL,NULL,SOCK_CLOEXEC);if(fd<0) { if(errno==EINTR)continue;break; }
  pthread_mutex_lock(&clients_mutex);c->fd=fd;bool stop=atomic_load(&stopping);pthread_mutex_unlock(&clients_mutex);
  struct timeval timeout={.tv_sec=30};setsockopt(fd,SOL_SOCKET,SO_SNDTIMEO,&timeout,sizeof(timeout));
  while(!stop&&!atomic_load(&stopping)&&!serve_request(c)) {}
  pthread_mutex_lock(&clients_mutex);c->fd=-1;pthread_mutex_unlock(&clients_mutex);close(fd);
 }
 // All I/O completions and socket writes have joined before workspace release.
 spdk_free(c->buffer);c->buffer=NULL;c->buffer_size=0;
 atomic_fetch_sub(&running_clients,1);return NULL;
}
static void stop_message(void *arg) { spdk_app_start_shutdown();(void)arg; }
static int initialize_store(void) {
 uint8_t *blocks=dma_alloc(PAGE*device_count);if(!blocks)return -ENOMEM;int rc=0;
 for(unsigned i=0;i<device_count;i++) { rc=io_call(&devices[i],READ_IO,blocks+PAGE*i,0,PAGE);if(rc)goto done; }
 if(format_requested) {
  for(unsigned i=0;i<device_count;i++)if(!memcmp(blocks+PAGE*i,"CPFSSP01",8)&&valid(blocks+PAGE*i,PAGE)) {
   struct spdk_uuid prior;memcpy(&prior,blocks+PAGE*i+32,16);char text[SPDK_UUID_STRING_LEN],full[64];spdk_uuid_fmt_lower(text,sizeof(text),&prior);snprintf(full,sizeof(full),"spdk-v1:%s",text);
   if(!replace_identity||strcmp(replace_identity,full)) { rc=-EEXIST;goto done; }
  }
  struct spdk_uuid uuid;spdk_uuid_generate(&uuid);memcpy(store_uuid,&uuid,16);
  for(unsigned i=0;i<device_count;i++) { uint8_t *b=blocks+PAGE*i;make_super(b,i);rc=io_call(&devices[i],WRITE_IO,b,0,PAGE);if(rc)goto done; }
  for(unsigned i=0;i<device_count;i++) { make_anchor(blocks,&devices[i],0,DATA_START);rc=io_call(&devices[i],WRITE_IO,blocks,PAGE,PAGE);if(!rc)rc=io_call(&devices[i],WRITE_IO,blocks,PAGE*2,PAGE);memset(blocks,0,PAGE);if(!rc)rc=io_call(&devices[i],WRITE_IO,blocks,DATA_START,PAGE);if(!rc)rc=flush_device(&devices[i]);if(rc)goto done; }
 } else {
  for(unsigned i=0;i<device_count;i++)if(!check_super(blocks+PAGE*i,i)) { rc=-EILSEQ;goto done; }
  memcpy(store_uuid,blocks+32,16);
  for(unsigned i=0;i<device_count;i++)if(memcmp(blocks+PAGE*i+32,store_uuid,16)) { rc=-EILSEQ;goto done; }
  for(unsigned i=0;i<device_count;i++) { rc=recover_device(&devices[i]);if(rc)goto done; }
 }
 struct spdk_uuid uuid;memcpy(&uuid,store_uuid,16);char text[SPDK_UUID_STRING_LEN];spdk_uuid_fmt_lower(text,sizeof(text),&uuid);snprintf(identity,sizeof(identity),"spdk-v1:%s",text);
 done:spdk_free(blocks);return rc;
}
static void *initialize_worker(void *unused) {
 (void)unused;int affinity=pthread_setaffinity_np(pthread_self(),sizeof(worker_cpus),&worker_cpus);
 if(affinity)fprintf(stderr,"initializer affinity: %s\n",strerror(affinity));
 int rc=initialize_store();
 if(rc) { fprintf(stderr,"compactfs-spdk: initialize/recover failed: %s (%d)\n",strerror(-rc),rc);exit_status=1; }
 else if(format_requested)fprintf(stdout,"formatted %s on %u members\n",identity,device_count);
 else {
  struct sockaddr_un address={.sun_family=AF_UNIX};struct stat st;
  if(strlen(socket_path)>=sizeof(address.sun_path)||!lstat(socket_path,&st))rc=-EEXIST;
  else {
   memcpy(address.sun_path,socket_path,strlen(socket_path)+1);listener=socket(AF_UNIX,SOCK_STREAM|SOCK_CLOEXEC,0);
   if(listener<0||bind(listener,(struct sockaddr *)&address,sizeof(address)))rc=-errno;
   else if(lstat(socket_path,&st))rc=-errno;
   else { socket_inode=st.st_ino;if(chmod(socket_path,0600)||listen(listener,128))rc=-errno; }
  }
  if(!rc)for(unsigned i=0;i<client_count;i++) {
   pthread_mutex_lock(&clients_mutex);clients[i].fd=-1;atomic_fetch_add(&running_clients,1);
   int err=pthread_create(&clients[i].thread,NULL,client_worker,&clients[i]);
   if(!err)clients[i].started=true;
   pthread_mutex_unlock(&clients_mutex);
   if(err) { atomic_fetch_sub(&running_clients,1);rc=-err;break; }
  }
  if(rc) { fprintf(stderr,"compactfs-spdk: socket startup failed: %s\n",strerror(-rc));exit_status=1; }
  else fprintf(stdout,"ready %s socket=%s members=%u append-only\n",identity,socket_path,device_count);
 }
 fflush(stdout);atomic_store(&init_done,true);
 if(rc||format_requested)spdk_thread_send_msg(app_thread,stop_message,NULL);
 return NULL;
}
static int poll_stopped(void *unused) {
 (void)unused;if(!atomic_load(&init_done)||atomic_load(&running_clients))return SPDK_POLLER_IDLE;
 if(initializer_started)pthread_join(initializer,NULL);
 for(unsigned i=0;i<client_count;i++)if(clients[i].started)pthread_join(clients[i].thread,NULL);
 if(listener>=0) { close(listener);listener=-1; }
 if(socket_path&&socket_inode) { struct stat st;if(!lstat(socket_path,&st)&&st.st_ino==socket_inode)unlink(socket_path); }
 for(unsigned i=0;i<device_count;i++) {
  for(unsigned j=0;j<WRITE_SLOTS;j++)spdk_free(devices[i].writes[j].buffer);
  if(devices[i].channel)spdk_put_io_channel(devices[i].channel);
  if(devices[i].desc)spdk_bdev_close(devices[i].desc);
 }
 spdk_poller_unregister(&stop_poller);spdk_app_stop(exit_status);return SPDK_POLLER_BUSY;
}
static void shutdown_app(void) {
 atomic_store(&stopping,true);if(listener>=0)shutdown(listener,SHUT_RDWR);
 pthread_mutex_lock(&clients_mutex);for(unsigned i=0;i<client_count;i++)if(clients[i].started&&clients[i].fd>=0)shutdown(clients[i].fd,SHUT_RDWR);pthread_mutex_unlock(&clients_mutex);
 if(!stop_poller)stop_poller=SPDK_POLLER_REGISTER(poll_stopped,NULL,1000);
}
static void bdev_event(enum spdk_bdev_event_type type,struct spdk_bdev *bdev,void *ctx) { (void)type;(void)bdev;(void)ctx;exit_status=1;spdk_app_start_shutdown(); }
static void app_start(void *unused) {
 (void)unused;app_thread=spdk_get_thread();
 cpu_set_t original=worker_cpus;uint32_t core;
 SPDK_ENV_FOREACH_CORE(core) { if(core<CPU_SETSIZE)CPU_CLR(core,&worker_cpus); }
 if(!CPU_COUNT(&worker_cpus))worker_cpus=original;
 if(checksum("123456789",9)!=0xe3069283U) { fprintf(stderr,"CRC32C self-test failed\n");exit_status=1;atomic_store(&init_done,true);spdk_app_start_shutdown();return; }
 char *saved=NULL;
 for(char *name=strtok_r(member_names,",",&saved);name;name=strtok_r(NULL,",",&saved)) {
  if(device_count>=MAX_DEVS) { exit_status=1;break; }
  struct device *d=&devices[device_count];d->name=name;pthread_mutex_init(&d->writer,NULL);
  int rc=spdk_bdev_open_ext(name,true,bdev_event,NULL,&d->desc);
  if(rc) { fprintf(stderr,"cannot open bdev %s: %s\n",name,strerror(-rc));exit_status=1;break; }
  d->bdev=spdk_bdev_desc_get_bdev(d->desc);d->channel=spdk_bdev_get_io_channel(d->desc);d->block=spdk_bdev_get_block_size(d->bdev);d->bytes=spdk_bdev_get_num_blocks(d->bdev)*d->block;
  d->nvme_no_write_cache=!strcmp(spdk_bdev_get_module_name(d->bdev),"nvme")&&!spdk_bdev_has_write_cache(d->bdev);
  if(!d->channel||(d->block!=512&&d->block!=4096)||d->bytes<DATA_START+BEGIN_BYTES+PAGE*2) { exit_status=1;device_count++;break; }
  for(unsigned i=0;i<device_count;i++)if(!spdk_uuid_compare(spdk_bdev_get_uuid(d->bdev),spdk_bdev_get_uuid(devices[i].bdev)))exit_status=1;
  device_count++;
 }
 if(!exit_status&&!format_requested)for(unsigned i=0;i<device_count;i++)for(unsigned j=0;j<WRITE_SLOTS;j++) {
  devices[i].writes[j].buffer=dma_alloc(PAGE+CHUNK);
  if(!devices[i].writes[j].buffer) { fprintf(stderr,"cannot allocate bounded member write slots\n");exit_status=1; }
 }
 if(exit_status||!device_count) { atomic_store(&init_done,true);spdk_app_start_shutdown();return; }
 int rc=pthread_create(&initializer,NULL,initialize_worker,NULL);if(rc) { exit_status=1;atomic_store(&init_done,true);spdk_app_start_shutdown();return; }initializer_started=true;
}
enum { OPT_MEMBERS=0x8000,OPT_SOCKET,OPT_FORMAT,OPT_CLIENTS,OPT_ENTRIES,OPT_REPLACE };
static const struct option options[]={ {"members",required_argument,NULL,OPT_MEMBERS},{"socket",required_argument,NULL,OPT_SOCKET},{"format",no_argument,NULL,OPT_FORMAT},{"max-clients",required_argument,NULL,OPT_CLIENTS},{"max-entries",required_argument,NULL,OPT_ENTRIES},{"replace-identity",required_argument,NULL,OPT_REPLACE},{NULL,0,NULL,0} };
static int parse_option(int ch,char *arg) {
 switch(ch) {
 case OPT_MEMBERS:free(member_names);member_names=strdup(arg);return member_names?0:-ENOMEM;
 case OPT_SOCKET:free(socket_path);socket_path=strdup(arg);return socket_path?0:-ENOMEM;
 case OPT_FORMAT:format_requested=true;return 0;
 case OPT_REPLACE:free(replace_identity);replace_identity=strdup(arg);return replace_identity?0:-ENOMEM;
 case OPT_CLIENTS:client_count=(unsigned)strtoul(arg,NULL,10);return client_count&&client_count<=MAX_CLIENTS?0:-EINVAL;
 case OPT_ENTRIES:max_entries=(size_t)strtoull(arg,NULL,10);return max_entries&&max_entries<=1048576?0:-EINVAL;
 default:return -EINVAL;
 }
}
static void usage(void) { printf(" --members bdev0,bdev1  complete ordered member list (required)\n --socket PATH          owned Unix socket (required for serve)\n --format               initialize unknown members and exit; refuses existing valid format\n --replace-identity ID  with --format only: explicitly replace this existing store identity\n --max-clients N        fixed socket worker bound (default128,max128)\n --max-entries N        persistent key/tombstone index bound (default/max1048576)\nExperimental append-only object store: no physical reclaim.\n"); }
int main(int argc,char **argv) {
 if(sched_getaffinity(0,sizeof(worker_cpus),&worker_cpus)) { perror("sched_getaffinity");return 1; }
 struct spdk_app_opts opts;spdk_app_opts_init(&opts,sizeof(opts));opts.name="compactfs-spdk";opts.shutdown_cb=shutdown_app;
 int rc=spdk_app_parse_args(argc,argv,&opts,"",options,parse_option,usage);
 if(rc!=SPDK_APP_PARSE_ARGS_SUCCESS)return rc==SPDK_APP_PARSE_ARGS_HELP?0:1;
 if(!member_names||(!format_requested&&!socket_path)||(replace_identity&&!format_requested)) { usage();return 1; }
 for(unsigned i=0;i<MAX_CLIENTS;i++)clients[i].fd=-1;
 rc=spdk_app_start(&opts,app_start,NULL);spdk_app_fini();
 for(unsigned i=0;i<BUCKETS;i++) { struct entry *e=index_buckets[i];while(e) { struct entry *next=e->next;free(e->key);free(e);e=next; } }
 free(socket_path);free(member_names);free(replace_identity);return rc?1:exit_status;
}

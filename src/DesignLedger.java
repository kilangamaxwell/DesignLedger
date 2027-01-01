import com.sun.net.httpserver.*;
import java.io.*;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.*;
import java.util.regex.Pattern;

/** A teaching-scale distributed property service, using only Java 21 standard APIs. */
public class DesignLedger {
    static final Pattern ID = Pattern.compile("[a-zA-Z0-9_-]{1,64}");
    static final int MAX_BODY=8192, MAX_RECORDS=5000;
    static final long TTL_MS=30_000;
    static final String JSON="application/json; charset=utf-8";
    static final HttpClient CLIENT=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(1)).build();
    record Asset(String id,String category,String material,double massKg,long version) {
        String json(){return "{\"id\":"+quote(id)+",\"category\":"+quote(category)+",\"material\":"+quote(material)+",\"massKg\":"+massKg+",\"version\":"+version+"}";}
        String row(){return String.join("\t",id,category,material,Double.toString(massKg),Long.toString(version));}
        static Asset parse(String row) {
            var fields=row.split("\t",-1);
            if(fields.length!=5) throw new IllegalArgumentException("invalid stored record");
            return new Asset(token(fields[0],"id"),token(fields[1],"category"),token(fields[2],"material"),mass(fields[3]),Long.parseLong(fields[4]));
        }
    }
    record Cached(Asset asset,long expires) {}
    record Query(String category,double minMass,String sort,int limit,int offset) {
        static Query from(Map<String,String> p) {
            for(String k:p.keySet()) if(!Set.of("category","minMass","sort","limit","offset").contains(k)) throw new Bad(400,"unknown query parameter: "+k);
            String cat=p.containsKey("category")?token(p.get("category"),"category"):null;
            String sort=p.getOrDefault("sort","id");
            if(!Set.of("id","massAsc","massDesc").contains(sort)) throw new Bad(400,"invalid sort");
            return new Query(cat,mass(p.getOrDefault("minMass","0")),sort,integer(p.getOrDefault("limit","50"),1,200,"limit"),integer(p.getOrDefault("offset","0"),0,10000,"offset"));
        }
    }
    static class Bad extends RuntimeException {
        final int status;
        Bad(int status,String message){super(message);this.status=status;}
    }
    static final class Store {
        final Path file;
        final ReentrantReadWriteLock lock=new ReentrantReadWriteLock();
        final Map<String,Asset> data=new HashMap<>();
        final Map<String,Set<String>> index=new HashMap<>();
        final Map<String,Cached> cache=new LinkedHashMap<>(128,.75f,true) {
            protected boolean removeEldestEntry(Map.Entry<String,Cached> entry){return size()>256;}
        };
        final LongAdder hits=new LongAdder(), misses=new LongAdder(), writes=new LongAdder(), conflicts=new LongAdder();
        Store(Path file) throws IOException {
            this.file=file.toAbsolutePath(); Files.createDirectories(this.file.getParent());
            if(Files.exists(this.file)) for(String line:Files.readAllLines(this.file)) if(!line.isBlank()){
                Asset a=Asset.parse(line);
                if(a.version()<1 || data.put(a.id(),a)!=null || data.size()>MAX_RECORDS) throw new IOException("invalid snapshot");
            }
            rebuildIndex();
        }
        void rebuildIndex(){
            index.clear();
            for(Asset a:data.values()) index.computeIfAbsent(a.category(),x->new HashSet<>()).add(a.id());
        }
        Asset get(String id) {
            lock.readLock().lock();
            try {
                synchronized(cache){
                    Cached c=cache.get(id);
                    if(c!=null && c.expires()>System.currentTimeMillis()){hits.increment();return c.asset();}
                    cache.remove(id); misses.increment();
                    Asset a=data.get(id); if(a==null) throw new Bad(404,"asset not found");
                    cache.put(id,new Cached(a,System.currentTimeMillis()+TTL_MS)); return a;
                }
            } finally {lock.readLock().unlock();}
        }
        Asset put(String id,String category,String material,double mass,long expected) throws IOException {
            lock.writeLock().lock();
            try {
                Asset old=data.get(id);
                long current=old==null?0:old.version();
                if(old!=null && old.category().equals(category) && old.material().equals(material) && Double.compare(old.massKg(),mass)==0) return old; // replay is a no-op
                if(current!=expected){conflicts.increment();throw new Bad(409,"version conflict: current="+current);}
                if(old==null && data.size()>=MAX_RECORDS) throw new Bad(507,"shard capacity reached");
                Asset next=new Asset(id,category,material,mass,current+1);
                // Commit a complete replacement snapshot before exposing the new record to readers.
                Map<String,Asset> proposed=new HashMap<>(data); proposed.put(id,next);
                Path temp=Files.createTempFile(file.getParent(),"snapshot-",".tmp");
                try {
                    try(var out=new FileOutputStream(temp.toFile())){
                        for(Asset a:proposed.values().stream().sorted(Comparator.comparing(Asset::id)).toList()) out.write((a.row()+"\n").getBytes(StandardCharsets.UTF_8));
                        out.getFD().sync();
                    }
                    Files.move(temp,file,StandardCopyOption.REPLACE_EXISTING,StandardCopyOption.ATOMIC_MOVE);
                } finally {Files.deleteIfExists(temp);}
                data.put(id,next); rebuildIndex(); synchronized(cache){cache.remove(id);} writes.increment(); return next;
            } finally {lock.writeLock().unlock();}
        }
        List<Asset> select(Query q) {
            lock.readLock().lock();
            try {
                var candidates=q.category()==null?data.keySet():index.getOrDefault(q.category(),Set.of());
                return candidates.stream().map(data::get).filter(a->a.massKg()>=q.minMass()).toList();
            } finally {lock.readLock().unlock();}
        }
        String metrics(){
            lock.readLock().lock();
            try{return "{\"records\":"+data.size()+",\"cacheHits\":"+hits.sum()+",\"cacheMisses\":"+misses.sum()+",\"writes\":"+writes.sum()+",\"versionConflicts\":"+conflicts.sum()+"}";}
            finally{lock.readLock().unlock();}
        }
    }
    static String quote(String s){
        var b=new StringBuilder("\"");
        for(char c:s.toCharArray()){
            switch(c){case '"'->b.append("\\\"");case '\\'->b.append("\\\\");case '\n'->b.append("\\n");case '\r'->b.append("\\r");case '\t'->b.append("\\t");default->{if(c<32)b.append(String.format("\\u%04x",(int)c));else b.append(c);}}
        }
        return b.append('"').toString();
    }
    static String token(String s,String name){if(s==null||!ID.matcher(s).matches())throw new Bad(400,"invalid "+name+" (use 1-64 letters, digits, hyphens or underscores)");return s;}
    static double mass(String s){try{double n=Double.parseDouble(s);if(!Double.isFinite(n)||n<0||n>1e9)throw new NumberFormatException();return n==0?0:n;}catch(Exception e){throw new Bad(400,"invalid mass (0 to 1e9 kg)");}}
    static int integer(String s,int min,int max,String label){try{int n=Integer.parseInt(s);if(n<min||n>max)throw new NumberFormatException();return n;}catch(Exception e){throw new Bad(400,"invalid "+label);}}
    static long version(String s){try{long n=Long.parseLong(s);if(n<0)throw new NumberFormatException();return n;}catch(Exception e){throw new Bad(400,"expectedVersion must be a nonnegative integer");}}
    static Map<String,String> fields(String s) {
        Map<String,String> m=new HashMap<>();
        if(s==null||s.isEmpty())return m;
        try {
            for(String pair:s.split("&",-1)){
                int equals=pair.indexOf('='); if(equals<1)throw new Bad(400,"invalid form/query field");
                String key=URLDecoder.decode(pair.substring(0,equals),StandardCharsets.UTF_8);
                String val=URLDecoder.decode(pair.substring(equals+1),StandardCharsets.UTF_8);
                if(m.putIfAbsent(key,val)!=null)throw new Bad(400,"duplicate field: "+key);
            }
        }catch(IllegalArgumentException e){throw new Bad(400,"invalid percent encoding");}
        return m;
    }
    static void send(HttpExchange x,int code,String type,String body) throws IOException {
        byte[] bytes=body.getBytes(StandardCharsets.UTF_8); x.getResponseHeaders().set("Content-Type",type);x.getResponseHeaders().set("Cache-Control","no-store");
        x.sendResponseHeaders(code,bytes.length);try(var out=x.getResponseBody()){out.write(bytes);}
    }
    static String error(String msg){return "{\"error\":"+quote(msg)+"}";}
    static String idFrom(String p){return token(p.substring("/v1/assets/".length()),"id");}
    static byte[] body(HttpExchange x)throws IOException{
        String content=x.getRequestHeaders().getFirst("Content-Type");
        if(content==null||!content.split(";",2)[0].trim().equalsIgnoreCase("application/x-www-form-urlencoded"))throw new Bad(415,"expected application/x-www-form-urlencoded");
        byte[] bytes=x.getRequestBody().readNBytes(MAX_BODY+1);if(bytes.length>MAX_BODY)throw new Bad(413,"request body too large");return bytes;
    }
    static void node(HttpExchange x,Store store) throws Exception {
        String p=x.getRequestURI().getPath(),method=x.getRequestMethod();
        if(p.equals("/health")&&method.equals("GET")){send(x,200,JSON,"{\"status\":\"up\"}");return;}
        if(p.equals("/metrics")&&method.equals("GET")){send(x,200,JSON,store.metrics());return;}
        if(p.equals("/internal/assets")&&method.equals("GET")){
            Query q=Query.from(fields(x.getRequestURI().getRawQuery()));
            send(x,200,"text/tab-separated-values; charset=utf-8",String.join("\n",store.select(q).stream().map(Asset::row).toList()));return;
        }
        if(p.startsWith("/v1/assets/")){
            String id=idFrom(p);
            if(method.equals("GET")){send(x,200,JSON,store.get(id).json());return;}
            if(method.equals("PUT")){
                var f=fields(new String(body(x),StandardCharsets.UTF_8));
                if(!f.keySet().equals(Set.of("category","material","massKg","expectedVersion")))throw new Bad(400,"required fields: category, material, massKg, expectedVersion");
                Asset a=store.put(id,token(f.get("category"),"category"),token(f.get("material"),"material"),mass(f.get("massKg")),version(f.get("expectedVersion")));
                send(x,200,JSON,a.json());return;
            }
            throw new Bad(405,"method not allowed");
        }
        throw new Bad(404,"route not found");
    }
    static HttpResponse<String> call(String base,String path,String method,byte[] data) throws Exception {
        var b=HttpRequest.newBuilder(URI.create(base+path)).timeout(Duration.ofSeconds(3));
        if(method.equals("PUT"))b.header("Content-Type","application/x-www-form-urlencoded").PUT(HttpRequest.BodyPublishers.ofByteArray(data));else b.GET();
        return CLIENT.send(b.build(),HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }
    static String queryString(Query q) {
        return "?minMass="+q.minMass()+(q.category()==null?"":"&category="+q.category());
    }
    static List<Asset> fetch(String node,Query q) {
        try {
            var r=call(node,"/internal/assets"+queryString(q),"GET",null);
            if(r.statusCode()!=200)throw new IOException("shard error");
            return r.body().lines().filter(s->!s.isBlank()).map(Asset::parse).toList();
        }catch(Exception e){throw new CompletionException(e);}
    }
    static String result(List<Asset> all,Query q) {
        Comparator<Asset> order=switch(q.sort()){case "massAsc"->Comparator.comparingDouble(Asset::massKg).thenComparing(Asset::id);case "massDesc"->Comparator.comparingDouble(Asset::massKg).reversed().thenComparing(Asset::id);default->Comparator.comparing(Asset::id);};
        double total=all.stream().mapToDouble(Asset::massKg).sum();
        var page=all.stream().sorted(order).skip(q.offset()).limit(q.limit()).map(Asset::json).toList();
        return "{\"count\":"+all.size()+",\"totalMassKg\":"+total+",\"averageMassKg\":"+(all.isEmpty()?"null":Double.toString(total/all.size()))+",\"offset\":"+q.offset()+",\"limit\":"+q.limit()+",\"items\":["+String.join(",",page)+"]}";
    }
    static void gateway(HttpExchange x,List<String> nodes,ExecutorService workers)throws Exception {
        String p=x.getRequestURI().getPath(),m=x.getRequestMethod();
        if(p.equals("/health")&&m.equals("GET")){send(x,200,JSON,"{\"status\":\"up\",\"role\":\"gateway\",\"configuredShards\":"+nodes.size()+"}");return;}
        if(p.equals("/v1/assets")&&m.equals("GET")){
            Query q=Query.from(fields(x.getRequestURI().getRawQuery()));
            var tasks=nodes.stream().map(n->CompletableFuture.supplyAsync(()->fetch(n,q),workers)).toList();
            List<Asset> all=new ArrayList<>();
            try{for(var t:tasks)all.addAll(t.join());}catch(CompletionException e){throw new Bad(503,"one or more shards unavailable; no partial results returned");}
            send(x,200,JSON,result(all,q));return;
        }
        if(p.startsWith("/v1/assets/")){
            String id=idFrom(p); if(!m.equals("GET")&&!m.equals("PUT"))throw new Bad(405,"method not allowed");
            byte[] data=m.equals("PUT")?body(x):null;
            String target=nodes.get(Math.floorMod(id.hashCode(),nodes.size()));
            HttpResponse<String> response;
            try{response=call(target,"/v1/assets/"+id,m,data);}catch(Exception e){throw new Bad(503,"target shard unavailable");}
            send(x,response.statusCode(),JSON,response.body());return;
        }
        throw new Bad(404,"route not found");
    }
    interface Handler { void apply(HttpExchange x)throws Exception; }
    static void mainServer(int port,Handler handler)throws IOException {
        var server=HttpServer.create(new InetSocketAddress(System.getenv().getOrDefault("BIND_HOST","127.0.0.1"),port),64);
        ExecutorService requests=Executors.newVirtualThreadPerTaskExecutor();
        Semaphore permits=new Semaphore(128);
        server.setExecutor(requests);
        server.createContext("/",x->{
            boolean acquired=permits.tryAcquire();
            try{
                if(!acquired){send(x,429,JSON,error("server busy"));return;}
                handler.apply(x);
            }catch(Bad e){try{send(x,e.status,JSON,error(e.getMessage()));}catch(IOException ignored){}}
             catch(Exception e){System.err.println(e);try{send(x,500,JSON,error("internal server error"));}catch(IOException ignored){}}
            finally{if(acquired)permits.release();x.close();}
        });
        Runtime.getRuntime().addShutdownHook(new Thread(()->{server.stop(1);requests.shutdown();}));server.start();System.out.println("Listening on "+port);
    }
    public static void main(String[] args)throws Exception {
        if(args.length<3)throw new IllegalArgumentException("Usage: java DesignLedger.java node PORT SNAPSHOT | gateway PORT NODE_URL NODE_URL...");
        int port=Integer.parseInt(args[1]);
        if(args[0].equals("node")){Store s=new Store(Path.of(args[2])); mainServer(port,x->node(x,s));}
        else if(args[0].equals("gateway")){List<String> nodes=List.of(Arrays.copyOfRange(args,2,args.length));ExecutorService workers=Executors.newVirtualThreadPerTaskExecutor();Runtime.getRuntime().addShutdownHook(new Thread(workers::shutdown));mainServer(port,x->gateway(x,nodes,workers));}
        else throw new IllegalArgumentException("unknown mode");
    }
}

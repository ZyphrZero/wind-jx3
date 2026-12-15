package com.hidewnd.winds.scout.repository;

import com.hidewnd.winds.scout.config.ScoutMongoTimeConverter;
import com.hidewnd.winds.scout.dto.WeiboMonitorSnapshot;
import com.hidewnd.winds.scout.dto.WeiboMonitorRecord;
import org.bson.Document;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.index.Index;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Repository;

import java.time.Clock;
import java.time.Duration;
import java.util.Date;
import java.util.List;

/** 租约持有者发布的调度快照，以及七天逐次监听记录。 */
@Repository
public class WeiboMonitorRepository {
    private static final String LOCKS = "weibo_monitor_lock";
    private static final String RECORDS = "weibo_monitor_records";
    private final MongoTemplate mongo;
    private final Clock clock;
    private boolean indexed;

    public WeiboMonitorRepository(MongoTemplate mongo, Clock clock) {
        this.mongo = mongo;
        this.clock = clock;
    }

    private synchronized void ensureIndexes() {
        if (!indexed) {
            mongo.indexOps(RECORDS).ensureIndex(new Index().on("finishedAt", Sort.Direction.ASC).expire(Duration.ofDays(7)));
            mongo.indexOps(RECORDS).ensureIndex(new Index().on("finishedAt", Sort.Direction.DESC).on("_id", Sort.Direction.DESC));
            indexed = true;
        }
    }

    public void saveSnapshot(String owner, WeiboMonitorSnapshot snapshot) {
        mongo.updateFirst(Query.query(Criteria.where("_id").is("weibo-poll").and("owner").is(owner)
                        .and("lease_until").gt(ScoutMongoTimeConverter.FORMATTER.format(clock.instant()))),
                new Update().set("snapshot", snapshot).set("snapshotOwner", owner), LOCKS);
    }

    public WeiboMonitorSnapshot snapshot() {
        Document lock = mongo.findById("weibo-poll", Document.class, LOCKS);
        // 换主后必须等待新实例采样，旧快照不能借新租约继续显示为新鲜数据。
        if (lock == null || lock.getString("owner") == null
                || !lock.getString("owner").equals(lock.getString("snapshotOwner"))
                || lock.getString("lease_until") == null
                || lock.getString("lease_until").compareTo(ScoutMongoTimeConverter.FORMATTER.format(clock.instant())) <= 0) {
            return null;
        }
        Document snapshot = lock.get("snapshot", Document.class);
        return snapshot == null ? null : mongo.getConverter().read(WeiboMonitorSnapshot.class, snapshot);
    }

    public void saveRecord(WeiboMonitorRecord record) {
        ensureIndexes();
        mongo.insert(record, RECORDS);
    }

    public long countRecords() {
        return mongo.count(recent(), RECORDS);
    }

    public List<WeiboMonitorRecord> records(int page, int pageSize) {
        return mongo.find(recent().with(Sort.by(Sort.Order.desc("finishedAt"), Sort.Order.desc("_id")))
                .skip((long) (page - 1) * pageSize).limit(pageSize), WeiboMonitorRecord.class, RECORDS);
    }

    public long deleteRecords(List<String> ids) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        return mongo.remove(Query.query(Criteria.where("_id").in(ids)), RECORDS).getDeletedCount();
    }

    public long deleteAllRecords() {
        return mongo.remove(new Query(), RECORDS).getDeletedCount();
    }

    public long deleteRecordsBefore(int days) {
        if (days <= 0) {
            return 0;
        }
        Date cutoff = Date.from(clock.instant().minus(Duration.ofDays(days)));
        return mongo.remove(Query.query(Criteria.where("finishedAt").lt(cutoff)), RECORDS).getDeletedCount();
    }

    private Query recent() {
        // TTL 清理异步执行，查询同时限定七天窗口。
        return Query.query(Criteria.where("finishedAt").gt(Date.from(clock.instant().minus(Duration.ofDays(7)))));
    }
}

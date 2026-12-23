package org.example.r86s;

import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Word list and practice records of the ja study app (JA_WORD, JA_PRACTICE).
 * Part of speech, verb class and form codes are kept as the strings the app stores; the app owns their meaning.
 */
final class JaStore {
    static final Set<String> PARTS = Set.of("VERB", "NOUN", "I_ADJECTIVE", "NA_ADJECTIVE", "ADVERB", "OTHER");
    static final Set<String> VERB_CLASSES = Set.of("GODAN", "ICHIDAN", "IRREGULAR");
    static final Set<String> FORMS = Set.of("TE", "TA", "NAI", "MASU", "POT", "PASS", "CAUS", "CAUP", "VOL", "IMP",
            "PROH", "BA", "TARA", "NBA", "NKAT", "MNEG", "MTA", "MNTA");
    static final int PAGE_SIZE = 100;

    private static final ZoneId STUDY_ZONE = ZoneId.of("Asia/Shanghai");
    private static final String WORD_COLUMNS = "w.word_id, w.term, w.reading, w.part_of_speech, w.verb_class, w.meaning, w.example";

    // Keep today's review queue and the dashboard's due count on the same predicate.
    private static final String FORM_STATE = """
            WITH ranked_attempts AS (
                SELECT word_id, form_code, is_correct, practice_day,
                       ROW_NUMBER() OVER (
                           PARTITION BY word_id, form_code ORDER BY practiced_at DESC, attempt_id DESC
                       ) AS recency
                FROM ja_practice
            ), form_state AS (
                SELECT word_id, form_code,
                       MAX(CASE WHEN recency = 1 THEN is_correct END) AS last_correct,
                       MAX(CASE WHEN recency = 1 THEN practice_day END) AS last_day,
                       COUNT(DISTINCT CASE WHEN is_correct = 1 THEN practice_day END) AS correct_days
                FROM ranked_attempts
                GROUP BY word_id, form_code
            ), due_forms AS (
                SELECT * FROM form_state
                WHERE last_correct = 0
                   OR (correct_days < 2 AND last_day < ?)
                   OR (correct_days >= 2 AND last_day <= ?)
            )
            """;

    private static final String STATS = FORM_STATE + """
            SELECT (SELECT COUNT(*) FROM ja_word) AS collected,
                   (SELECT COUNT(*) FROM (
                       SELECT word_id FROM form_state
                       WHERE last_correct = 1 AND correct_days >= 2 AND form_code IN ('TE', 'TA', 'NAI', 'MASU')
                       GROUP BY word_id HAVING COUNT(*) = 4
                   )) AS mastered,
                   (SELECT COUNT(DISTINCT word_id) FROM due_forms) AS due,
                   (SELECT COUNT(*) FROM ja_practice) AS attempted,
                   (SELECT COUNT(*) FROM ja_practice WHERE is_correct = 1) AS correct
            FROM dual
            """;

    private static final String REVIEWS = FORM_STATE + "SELECT " + WORD_COLUMNS + ", d.form_code " + """
            FROM due_forms d JOIN ja_word w ON w.word_id = d.word_id
            ORDER BY d.last_correct, d.last_day, d.word_id, d.form_code
            FETCH FIRST 100 ROWS ONLY
            """;

    record Word(long id, String term, String reading, String pos, String verbClass, String meaning, String example) {
    }

    record Stats(long collected, long mastered, long due, long attempted, long correct) {
    }

    record Review(Word word, String form) {
    }

    record Attempt(String form, String answer, String expected, boolean correct) {
    }

    record Page<T>(List<T> items) {
    }

    /** A request the app can fix: duplicate word, missing word, wrong kind of word, reused request ID. */
    static final class Rejected extends Exception {
        private final int status;
        private final String code;

        Rejected(int status, String code, String message) {
            super(message);
            this.status = status;
            this.code = code;
        }

        int status() {
            return status;
        }

        String code() {
            return code;
        }
    }

    private final AppConfig.Database database;

    JaStore(AppConfig.Database database) {
        this.database = database;
    }

    List<Word> words(String query, String part, long offset) throws SQLException {
        String sql = "SELECT " + WORD_COLUMNS + " FROM ja_word w WHERE 1=1";
        if (part != null) {
            sql += " AND w.part_of_speech = ?";
        }
        if (query != null) {
            sql += """
                     AND (LOWER(w.term) LIKE LOWER(?) ESCAPE '!' OR LOWER(w.reading) LIKE LOWER(?) ESCAPE '!'
                          OR LOWER(w.meaning) LIKE LOWER(?) ESCAPE '!')
                    """;
        }
        sql += " ORDER BY w.word_id DESC OFFSET ? ROWS FETCH NEXT ? ROWS ONLY";
        try (Connection connection = database.connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
            int field = 1;
            if (part != null) {
                statement.setString(field++, part);
            }
            if (query != null) {
                String pattern = "%" + query.replace("!", "!!").replace("%", "!%").replace("_", "!_") + "%";
                statement.setString(field++, pattern);
                statement.setString(field++, pattern);
                statement.setString(field++, pattern);
            }
            statement.setLong(field++, offset);
            statement.setInt(field, PAGE_SIZE);
            try (ResultSet rows = statement.executeQuery()) {
                List<Word> matches = new ArrayList<>();
                while (rows.next()) {
                    matches.add(readWord(rows));
                }
                return matches;
            }
        }
    }

    Word add(Word word) throws SQLException, Rejected {
        String sql = "INSERT INTO ja_word (term, reading, part_of_speech, verb_class, meaning, example) VALUES (?, ?, ?, ?, ?, ?)";
        try (Connection connection = database.connect();
             PreparedStatement statement = connection.prepareStatement(sql, new String[]{"WORD_ID"})) {
            bindWord(statement, word);
            try {
                statement.executeUpdate();
            } catch (SQLException error) {
                if (TrafficRuleStore.duplicate(error)) throw duplicateWord();
                throw error;
            }
            try (ResultSet keys = statement.getGeneratedKeys()) {
                if (keys.next()) {
                    return new Word(keys.getLong(1), word.term(), word.reading(), word.pos(), word.verbClass(),
                            word.meaning(), word.example());
                }
                throw new SQLException("Oracle did not return the generated word ID.");
            }
        }
    }

    Word update(Word word) throws SQLException, Rejected {
        String sql = """
                UPDATE ja_word SET term = ?, reading = ?, part_of_speech = ?, verb_class = ?, meaning = ?, example = ?
                WHERE word_id = ?
                """;
        try (Connection connection = database.connect(); PreparedStatement statement = connection.prepareStatement(sql)) {
            bindWord(statement, word);
            statement.setLong(7, word.id());
            int changed;
            try {
                changed = statement.executeUpdate();
            } catch (SQLException error) {
                if (TrafficRuleStore.duplicate(error)) throw duplicateWord();
                throw error;
            }
            if (changed == 0) {
                throw new Rejected(404, "word_not_found", "这个词条已被删除。");
            }
            return word;
        }
    }

    void delete(long wordId) throws SQLException {
        try (Connection connection = database.connect()) {
            connection.setAutoCommit(false);
            try {
                try (PreparedStatement practice = connection.prepareStatement("DELETE FROM ja_practice WHERE word_id = ?")) {
                    practice.setLong(1, wordId);
                    practice.executeUpdate();
                }
                try (PreparedStatement word = connection.prepareStatement("DELETE FROM ja_word WHERE word_id = ?")) {
                    word.setLong(1, wordId);
                    word.executeUpdate();
                }
                connection.commit();
            } catch (SQLException | RuntimeException error) {
                rollback(connection, error);
                throw error;
            }
        }
    }

    Stats stats() throws SQLException {
        try (Connection connection = database.connect(); PreparedStatement statement = connection.prepareStatement(STATS)) {
            bindReviewDates(statement);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new SQLException("Statistics query returned no row.");
                }
                return new Stats(rows.getLong("collected"), rows.getLong("mastered"), rows.getLong("due"),
                        rows.getLong("attempted"), rows.getLong("correct"));
            }
        }
    }

    List<Review> reviews() throws SQLException {
        try (Connection connection = database.connect(); PreparedStatement statement = connection.prepareStatement(REVIEWS)) {
            bindReviewDates(statement);
            try (ResultSet rows = statement.executeQuery()) {
                List<Review> queue = new ArrayList<>();
                while (rows.next()) {
                    queue.add(new Review(readWord(rows), rows.getString("form_code")));
                }
                return queue;
            }
        }
    }

    void recordPractice(long wordId, List<Attempt> attempts, UUID requestId) throws SQLException, Rejected {
        try (Connection connection = database.connect()) {
            connection.setAutoCommit(false);
            try {
                // The word lock serializes retries of the same request, including from another device.
                requireVerb(connection, wordId);
                if (!alreadyRecorded(connection, wordId, attempts, requestId)) {
                    insertAttempts(connection, wordId, attempts, requestId);
                }
                connection.commit();
            } catch (SQLException | Rejected | RuntimeException error) {
                rollback(connection, error);
                throw error;
            }
        }
    }

    private static void requireVerb(Connection connection, long wordId) throws SQLException, Rejected {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT part_of_speech FROM ja_word WHERE word_id = ? FOR UPDATE")) {
            statement.setLong(1, wordId);
            try (ResultSet row = statement.executeQuery()) {
                if (!row.next()) {
                    throw new Rejected(404, "word_not_found", "找不到练习的词条。");
                }
                if (!"VERB".equals(row.getString(1))) {
                    throw new Rejected(400, "invalid_request", "变形练习需要选择动词。");
                }
            }
        }
    }

    private static boolean alreadyRecorded(Connection connection, long wordId, List<Attempt> attempts, UUID requestId)
            throws SQLException, Rejected {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT form_code, user_answer, expected, is_correct FROM ja_practice
                WHERE word_id = ? AND request_id = ?
                """)) {
            statement.setLong(1, wordId);
            statement.setString(2, requestId.toString());
            try (ResultSet rows = statement.executeQuery()) {
                var previous = new HashSet<Attempt>();
                while (rows.next()) {
                    previous.add(new Attempt(rows.getString(1), rows.getString(2), rows.getString(3), rows.getInt(4) == 1));
                }
                if (previous.isEmpty()) {
                    return false;
                }
                if (!previous.equals(new HashSet<>(attempts))) {
                    throw new Rejected(409, "practice_conflict", "这个练习请求 ID 已用于另一份答案。");
                }
                return true;
            }
        }
    }

    private static void insertAttempts(Connection connection, long wordId, List<Attempt> attempts, UUID requestId)
            throws SQLException {
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        Date studyDay = Date.valueOf(now.atZoneSameInstant(STUDY_ZONE).toLocalDate());
        try (PreparedStatement statement = connection.prepareStatement("""
                INSERT INTO ja_practice (word_id, request_id, form_code, user_answer, expected,
                                         is_correct, practiced_at, practice_day)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """)) {
            for (Attempt attempt : attempts) {
                statement.setLong(1, wordId);
                statement.setString(2, requestId.toString());
                statement.setString(3, attempt.form());
                statement.setString(4, attempt.answer());
                statement.setString(5, attempt.expected());
                statement.setInt(6, attempt.correct() ? 1 : 0);
                statement.setObject(7, now);
                statement.setDate(8, studyDay);
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private static void bindWord(PreparedStatement statement, Word word) throws SQLException {
        statement.setString(1, word.term());
        statement.setString(2, word.reading());
        statement.setString(3, word.pos());
        statement.setString(4, word.verbClass());
        statement.setString(5, word.meaning());
        statement.setString(6, word.example());
    }

    private static void bindReviewDates(PreparedStatement statement) throws SQLException {
        LocalDate today = LocalDate.now(STUDY_ZONE);
        statement.setDate(1, Date.valueOf(today));
        statement.setDate(2, Date.valueOf(today.minusDays(7)));
    }

    private static Word readWord(ResultSet rows) throws SQLException {
        return new Word(rows.getLong("word_id"), rows.getString("term"), rows.getString("reading"),
                rows.getString("part_of_speech"), rows.getString("verb_class"), rows.getString("meaning"),
                rows.getString("example"));
    }

    private static Rejected duplicateWord() {
        return new Rejected(409, "word_conflict", "同写法、读音和词性的词条已收录。");
    }

    private static void rollback(Connection connection, Exception error) {
        try {
            connection.rollback();
        } catch (SQLException rollbackError) {
            error.addSuppressed(rollbackError);
        }
    }
}

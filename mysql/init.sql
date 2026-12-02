USE elearning_db;

CREATE TABLE IF NOT EXISTS learning_events (
    event_id                  INT AUTO_INCREMENT PRIMARY KEY,
    timestamp                 DATETIME NOT NULL,
    student_id                INT NOT NULL,
    course_id                 VARCHAR(10) NOT NULL,
    course_name               VARCHAR(200),
    lesson_id                 VARCHAR(20),
    action                    VARCHAR(50),
    device                    VARCHAR(20),
    study_duration_seconds    INT DEFAULT 0,
    lesson_progress_percentage INT DEFAULT 0,
    activity_status           VARCHAR(20) DEFAULT 'success',
    created_at                DATETIME DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_student  (student_id),
    INDEX idx_course   (course_id),
    INDEX idx_timestamp(timestamp)
);
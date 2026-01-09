USE notificari_db;

DROP TABLE IF EXISTS subscriptions;
DROP TABLE IF EXISTS users;

CREATE TABLE users (
  id INT AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(255) UNIQUE NOT NULL,
  password VARCHAR(255) NOT NULL
);

CREATE TABLE subscriptions (
  id INT AUTO_INCREMENT PRIMARY KEY,
  user_id INT NOT NULL,
  topic VARCHAR(255) NOT NULL,
  UNIQUE KEY unique_subscription (user_id, topic),
  FOREIGN KEY (user_id) REFERENCES users(id)
);

INSERT INTO users (username, password) VALUES
('user101', 'parola101'),
('user102', 'parola102'),
('user103', 'parola103');

-- Seeding subscriptions (fără comentarii după valori)
INSERT INTO subscriptions (user_id, topic) VALUES
(1, 'topic-stiri'),
(2, 'topic-sport'),
(3, 'topic-stiri'),
(3, 'topic-sport');

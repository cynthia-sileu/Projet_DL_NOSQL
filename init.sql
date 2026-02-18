-- ============================
-- TABLE CLIENTS
-- ============================
CREATE TABLE clients (
    id SERIAL PRIMARY KEY,
    nom VARCHAR(100),
    email VARCHAR(150),
    ville VARCHAR(100)
);

INSERT INTO clients (nom, email, ville) VALUES
('Alice Martin', 'alice.martin@example.com', 'Paris'),
('Bob Dupont', 'bob.dupont@example.com', 'Lyon'),
('Claire Leroy', 'claire.leroy@example.com', 'Marseille'),
('David Moreau', 'david.moreau@example.com', 'Toulouse');

-- ============================
-- TABLE PRODUITS
-- ============================
CREATE TABLE produits (
    id SERIAL PRIMARY KEY,
    nom VARCHAR(100),
    categorie VARCHAR(100),
    prix NUMERIC
);

INSERT INTO produits (nom, categorie, prix) VALUES
('Laptop Pro 15', 'Informatique', 1299),
('Souris Optique', 'Accessoires', 25),
('Clavier Mécanique', 'Accessoires', 89),
('Écran 27 pouces', 'Informatique', 299);

-- ============================
-- TABLE VENTES
-- ============================
CREATE TABLE ventes (
    id SERIAL PRIMARY KEY,
    client_id INT REFERENCES clients(id),
    produit_id INT REFERENCES produits(id),
    quantite INT,
    date_vente DATE
);

INSERT INTO ventes (client_id, produit_id, quantite, date_vente) VALUES
(1, 1, 1, '2024-01-10'),
(2, 2, 2, '2024-01-12'),
(3, 3, 1, '2024-01-15'),
(4, 4, 1, '2024-01-20'),
(1, 2, 3, '2024-01-22');

-- ============================
-- TABLE STOCKS
-- ============================
CREATE TABLE stocks (
    id SERIAL PRIMARY KEY,
    produit_id INT REFERENCES produits(id),
    quantite INT,
    entrepot VARCHAR(100)
);

INSERT INTO stocks (produit_id, quantite, entrepot) VALUES
(1, 50, 'Paris'),
(2, 200, 'Lyon'),
(3, 120, 'Marseille'),
(4, 80, 'Toulouse');
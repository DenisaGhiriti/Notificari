// C:\Users\HP\OneDrive\Desktop\Notificari\producer.js
const { Kafka } = require('kafkajs');
const Parser = require('rss-parser');
const parser = new Parser(); 

const KAFKA_BROKER = process.env.KAFKA_BROKER || 'localhost:9092';

const kafka = new Kafka({
    clientId: 'serviciu-postare',
    brokers: [KAFKA_BROKER] 
});

const producer = kafka.producer();

// Functie de intarziere (sleep)
const delay = ms => new Promise(resolve => setTimeout(resolve, ms));

// --- 1. Definirea Fluxurilor RSS (URL-uri Verificate) ---
const RSS_FEEDS = {
    'topic-stiri': { 
        url: 'https://www.digi24.ro/rss', 
        lastTitle: null 
    }, 
    'topic-sport': { 
        url: 'https://www.digisport.ro/rss', 
        lastTitle: null
    },
    'topic-tehnologie': { 
        url: 'https://www.zdnet.com/news/rss.xml',
        lastTitle: null
    },
    // URL REAL și FUNCȚIONAL: Avertizări ANM
    'topic-vreme': { 
        url: 'https://www.meteoromania.ro/avertizari-rss.php',
        lastTitle: null
    }
};

const run = async () => {
    // Logica de Retry pentru Conexiunea Kafka
    while (true) {
        try {
            await producer.connect();
            console.log('✅ Producător Kafka conectat.');
            break; 
        } catch (error) {
            console.error(`❌ Eroare la conectarea Producătorului. Se reîncearcă în 3 secunde...`);
            await delay(3000); 
        }
    }

    const sendNotification = async (titlu, continut, link, topicName) => {
        try {
            const message = JSON.stringify({
                titlu: titlu,
                continut: continut,
                link: link, 
                timestamp: new Date().toISOString()
            });

            await producer.send({
                topic: topicName,
                messages: [{ value: message }],
            });

            console.log(`[TRIMIS] pe ${topicName}: ${titlu}`);
        } catch (error) {
            console.error("Eroare la trimitere:", error);
        }
    };

    // --- 2. Funcția de Citire și Trimitere RSS ---
    const checkFeeds = async () => {
        for (const topicName in RSS_FEEDS) {
            const feedConfig = RSS_FEEDS[topicName];
            try {
                // Preia și parsează fluxul RSS
                const feed = await parser.parseURL(feedConfig.url);
                
                // Ne concentrăm pe primul element (cel mai nou)
                const latestItem = feed.items[0]; 

                if (latestItem && latestItem.title && latestItem.title !== feedConfig.lastTitle) {
                    
                    let notificationTitle = latestItem.title;
                    let notificationContent = latestItem.content || latestItem.description || latestItem.snippet || "Fără conținut.";
                    
                    // NOU: Logica specifică pentru Vreme (ANM)
                    if (topicName === 'topic-vreme') {
                        // 1. Curățăm conținutul de tag-uri HTML (inclusiv span-ul cu clasa)
                        const descriptionText = notificationContent.replace(/<[^>]+>/g, ' '); 
                        
                        // 2. Extrage Codul de alertă (GALBEN/PORTOCALIU/ROSU)
                        const codMatch = descriptionText.match(/COD\s*:\s*(GALBEN|PORTOCALIU|ROSU)/);
                        
                        // 3. Extrage zona afectată
                        // Căutăm textul care începe cu "In zona :"
                        const zonaMatch = descriptionText.match(/In zona :([^;]+);/);

                        const cod = codMatch ? codMatch[1].trim() : 'Nespecificat';
                        
                        // Trunchiem zona pentru a nu fi un titlu excesiv de lung
                        const zona = zonaMatch ? zonaMatch[1].trim().substring(0, 50) + '...' : 'Zone multiple';
                        
                        // Recompunem un titlu mai lizibil
                        notificationTitle = `[COD ${cod}] Avertizare ANM - ${zona}`;
                        
                        // Conținutul rămâne cel curățat
                        notificationContent = descriptionText; 
                    }
                    
                    await sendNotification(
                        notificationTitle, 
                        notificationContent, 
                        latestItem.link,
                        topicName
                    );
                    feedConfig.lastTitle = latestItem.title; // Marchez ca trimis
                }
            } catch (error) {
                // Afișează eroarea doar dacă nu este o eroare 404/server, indicând că feed-ul nu a putut fi citit
                if (!error.message.includes('404') && !error.message.includes('Server returned')) {
                     console.error(`Eroare la citirea RSS pentru ${topicName}:`, error.message);
                }
            }
        }
    };

    // Rulează citirea RSS la intervale regulate (la fiecare 10 secunde)
    console.log('Producătorul monitorizează fluxurile RSS (la fiecare 10 secunde)...');
    setInterval(checkFeeds, 10000); 
    checkFeeds(); // Rulează și la pornire
};

run().catch(console.error);